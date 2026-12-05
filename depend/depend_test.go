package depend_test

import (
	"testing"
	"time"

	"outletbus/depend"
	"outletbus/model"
)

func notice(id, key string, deps ...string) model.SourceNotice {
	return model.SourceNotice{ID: id, AggregateKey: key, Revision: 1, DependsOn: deps, State: model.NoticeOpen}
}

func snapshotWith(notices ...model.SourceNotice) model.Snapshot {
	s := model.NewSnapshot()
	for _, n := range notices {
		s.Notices[n.ID] = n
		agg := s.Aggregates[n.AggregateKey]
		if agg.Key == "" {
			agg = model.Aggregate{Key: n.AggregateKey, Version: 1}
		}
		s.Aggregates[n.AggregateKey] = agg
	}
	return s
}

func TestResolvePinsPrerequisiteVersion(t *testing.T) {
	s := snapshotWith(notice("n-1", "topic/a"))
	s.Aggregates["topic/a"] = model.Aggregate{Key: "topic/a", Version: 3}
	edges, err := depend.Resolve(s, notice("n-2", "topic/b", "n-1"))
	if err != nil {
		t.Fatal(err)
	}
	if len(edges) != 1 || edges[0] != (model.DependencyEdge{NoticeID: "n-1", AggregateKey: "topic/a", Version: 3}) {
		t.Fatalf("unexpected edges: %#v", edges)
	}
}

func TestResolveRejectsUnknownSelfAndCycles(t *testing.T) {
	s := snapshotWith(notice("n-1", "topic/a"), notice("n-2", "topic/b", "n-1"))
	if _, err := depend.Resolve(s, notice("n-3", "topic/c", "missing")); err == nil {
		t.Fatal("unknown prerequisite accepted")
	}
	if _, err := depend.Resolve(s, notice("n-3", "topic/c", "n-3")); err == nil {
		t.Fatal("self dependency accepted")
	}
	// n-1 revision 2 would close the loop n-1 -> n-2 -> n-1.
	if _, err := depend.Resolve(s, model.SourceNotice{ID: "n-1", AggregateKey: "topic/a", Revision: 2, DependsOn: []string{"n-2"}}); err == nil {
		t.Fatal("cyclic dependency accepted")
	}
	// A linear chain stays valid.
	if _, err := depend.Resolve(s, notice("n-3", "topic/c", "n-2")); err != nil {
		t.Fatalf("linear chain rejected: %v", err)
	}
}

func waitingDelivery(id, key, target string, edges ...model.DependencyEdge) model.Delivery {
	return model.Delivery{ID: id, AggregateKey: key, AggregateVersion: 1, Target: model.Target{ID: target}, State: model.DeliveryWaiting, WaitsFor: edges}
}

func TestEvaluateScopesConfirmationToSameTarget(t *testing.T) {
	s := snapshotWith(notice("n-1", "topic/a"))
	edge := model.DependencyEdge{NoticeID: "n-1", AggregateKey: "topic/a", Version: 1}
	s.Receipts["r-1"] = model.Receipt{ID: "r-1", AggregateKey: "topic/a", AggregateVersion: 1, TargetID: "other", State: model.DeliveryDelivered, CommittedAt: time.Now()}
	d := waitingDelivery("d-1", "topic/b", "mail-a", edge)
	if ok, _ := depend.Evaluate(s, d); ok {
		t.Fatal("receipt of a different target unlocked the dependency")
	}
	s.Receipts["r-2"] = model.Receipt{ID: "r-2", AggregateKey: "topic/a", AggregateVersion: 1, TargetID: "mail-a", State: model.DeliveryDelivered, CommittedAt: time.Now()}
	if ok, _ := depend.Evaluate(s, d); !ok {
		t.Fatal("same-target receipt did not confirm the dependency")
	}
}

func TestEvaluateBlockedVerdicts(t *testing.T) {
	edge := model.DependencyEdge{NoticeID: "n-1", AggregateKey: "topic/a", Version: 1}
	s := snapshotWith(notice("n-1", "topic/a"))
	d := waitingDelivery("d-1", "topic/b", "mail-a", edge)
	if _, cause := depend.Evaluate(s, d); cause != "" {
		t.Fatalf("pending prerequisite produced verdict %q", cause)
	}
	// Retracted prerequisite blocks even when an older receipt exists.
	s.Receipts["r-1"] = model.Receipt{ID: "r-1", AggregateKey: "topic/a", AggregateVersion: 1, TargetID: "mail-a", State: model.DeliveryDelivered, CommittedAt: time.Now()}
	agg := s.Aggregates["topic/a"]
	agg.Retracted = true
	s.Aggregates["topic/a"] = agg
	if _, cause := depend.Evaluate(s, d); cause != "dependency-retracted:n-1" {
		t.Fatalf("retracted prerequisite cause=%q", cause)
	}
	// A dead newest prerequisite delivery blocks when nothing was confirmed.
	s = snapshotWith(notice("n-1", "topic/a"))
	s.Deliveries["send-a"] = model.Delivery{ID: "send-a", AggregateKey: "topic/a", AggregateVersion: 2, Target: model.Target{ID: "mail-a"}, State: model.DeliveryDead}
	if _, cause := depend.Evaluate(s, d); cause != "dependency-dead:n-1" {
		t.Fatalf("dead prerequisite cause=%q", cause)
	}
	// A newer pending delivery means the prerequisite may still confirm.
	s.Deliveries["send-b"] = model.Delivery{ID: "send-b", AggregateKey: "topic/a", AggregateVersion: 3, Target: model.Target{ID: "mail-a"}, State: model.DeliveryRetry}
	if _, cause := depend.Evaluate(s, d); cause != "" {
		t.Fatalf("pending newer prerequisite produced verdict %q", cause)
	}
}

func TestReevaluateTransitionsAreTerminal(t *testing.T) {
	s := snapshotWith(notice("n-1", "topic/a"))
	edge := model.DependencyEdge{NoticeID: "n-1", AggregateKey: "topic/a", Version: 1}
	s.Deliveries["d-1"] = waitingDelivery("d-1", "topic/b", "mail-a", edge)
	now := time.Now()
	if got := depend.Reevaluate(&s, now); len(got) != 0 {
		t.Fatalf("unconfirmed prerequisite released: %#v", got)
	}
	agg := s.Aggregates["topic/a"]
	agg.Retracted = true
	s.Aggregates["topic/a"] = agg
	got := depend.Reevaluate(&s, now)
	if len(got) != 1 || got[0].To != model.DeliveryBlocked {
		t.Fatalf("expected one blocked transition, got %#v", got)
	}
	if s.Deliveries["d-1"].State != model.DeliveryBlocked || s.Deliveries["d-1"].BlockedCause == "" {
		t.Fatalf("delivery not blocked with cause: %#v", s.Deliveries["d-1"])
	}
	// Blocked is terminal: a later satisfying receipt does not revive it.
	s.Receipts["r-1"] = model.Receipt{ID: "r-1", AggregateKey: "topic/a", AggregateVersion: 1, TargetID: "mail-a", State: model.DeliveryDelivered, CommittedAt: now}
	if got := depend.Reevaluate(&s, now); len(got) != 0 {
		t.Fatalf("blocked delivery revived: %#v", got)
	}
}
