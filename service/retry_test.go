package service_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"outletbus/channel"
	"outletbus/fault"
	"outletbus/model"
	"outletbus/service"
	"outletbus/storage"
)

// driveDead runs the target's delivery through its retry backoff until it dies.
func driveDead(t *testing.T, f fixture, targetID string) {
	t.Helper()
	f.sink.Fail(targetID, 4)
	for _, backoff := range []time.Duration{0, time.Second, 2 * time.Second, 4 * time.Second} {
		f.manual.Advance(backoff)
		if _, err := f.svc.Dispatch(context.Background(), 8); err != nil {
			t.Fatal(err)
		}
	}
}

func outbox(t *testing.T, f fixture, targetID string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(filepath.Dir(f.db), "outbox", targetID+".jsonl"))
	if os.IsNotExist(err) {
		return ""
	}
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func TestRetryReopensOnlyTheDeadTarget(t *testing.T) {
	f := setup(t)
	if err := f.svc.ConfigureTargets("ops", targets()); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Publish(notice()); err != nil {
		t.Fatal(err)
	}
	driveDead(t, f, "hook-a")
	snap, _ := f.svc.Snapshot()
	dead := snap.Deliveries["send-incident/42-v1-hook-a"]
	if dead.State != model.DeliveryDead || dead.Attempt != 4 {
		t.Fatalf("expected dead delivery after 4 attempts, got %#v", dead)
	}
	res, err := f.svc.RetryDelivery("send-incident/42-v1-hook-a", service.RetryRequest{OperationID: "op-1", Reason: "channel restored"})
	if err != nil {
		t.Fatal(err)
	}
	if res.Replayed {
		t.Fatal("first call must not be a replay")
	}
	reopened := res.Delivery
	if reopened.State != model.DeliveryQueued {
		t.Fatalf("reopened state=%s", reopened.State)
	}
	if reopened.Attempt != dead.Attempt || reopened.LastError != dead.LastError {
		t.Fatalf("failure history lost: attempt=%d last_error=%q", reopened.Attempt, reopened.LastError)
	}
	if reopened.Payload.Digest != dead.Payload.Digest || reopened.Target.ID != "hook-a" {
		t.Fatal("payload or target facts changed")
	}
	if reopened.AttemptCeiling != dead.Attempt+4 {
		t.Fatalf("attempt ceiling=%d, want %d", reopened.AttemptCeiling, dead.Attempt+4)
	}
	snap, _ = f.svc.Snapshot()
	if snap.Deliveries["send-incident/42-v1-mail-a"].State != model.DeliveryDelivered {
		t.Fatal("sibling target of the same aggregate was touched")
	}
	if n, err := f.svc.Dispatch(context.Background(), 8); err != nil || n != 1 {
		t.Fatalf("dispatch after reopen n=%d err=%v", n, err)
	}
	snap, _ = f.svc.Snapshot()
	if snap.Deliveries["send-incident/42-v1-hook-a"].State != model.DeliveryDelivered {
		t.Fatal("reopened delivery did not deliver")
	}
	for _, r := range snap.Receipts {
		if r.DeliveryID == "send-incident/42-v1-hook-a" && r.Attempt != 5 {
			t.Fatalf("receipt attempt=%d, want 5 so failure history continues", r.Attempt)
		}
	}
}

func TestRetryOperationReplayAndConflict(t *testing.T) {
	f := setup(t)
	if err := f.svc.ConfigureTargets("ops", targets()); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Publish(notice()); err != nil {
		t.Fatal(err)
	}
	driveDead(t, f, "hook-a")
	req := service.RetryRequest{OperationID: "op-9", Attempts: 2, Reason: "restore"}
	first, err := f.svc.RetryDelivery("send-incident/42-v1-hook-a", req)
	if err != nil {
		t.Fatal(err)
	}
	if first.Delivery.AttemptCeiling != 6 {
		t.Fatalf("ceiling=%d, want 6", first.Delivery.AttemptCeiling)
	}
	if _, err := f.svc.Dispatch(context.Background(), 8); err != nil {
		t.Fatal(err)
	}
	replay, err := f.svc.RetryDelivery("send-incident/42-v1-hook-a", req)
	if err != nil {
		t.Fatal(err)
	}
	if !replay.Replayed {
		t.Fatal("expected replay of the first result")
	}
	if replay.Delivery.State != first.Delivery.State || replay.Delivery.AttemptCeiling != first.Delivery.AttemptCeiling {
		t.Fatalf("replay did not return the first result: %#v", replay.Delivery)
	}
	snap, _ := f.svc.Snapshot()
	if snap.Deliveries["send-incident/42-v1-hook-a"].State != model.DeliveryDelivered {
		t.Fatal("replay mutated current delivery state")
	}
	changed := req
	changed.Attempts = 3
	if _, err := f.svc.RetryDelivery("send-incident/42-v1-hook-a", changed); err == nil || !strings.Contains(err.Error(), "conflict") {
		t.Fatalf("reused operation id with changed content must be rejected, got %v", err)
	}
	if _, err := f.svc.RetryDelivery("send-incident/42-v1-mail-a", req); err == nil || !strings.Contains(err.Error(), "conflict") {
		t.Fatalf("operation id reused for another delivery must be rejected, got %v", err)
	}
	if _, err := f.svc.RetryDelivery("send-incident/42-v1-hook-a", service.RetryRequest{OperationID: "op-10"}); err == nil || !strings.Contains(err.Error(), "not dead") {
		t.Fatalf("retry of a non-dead delivery must be rejected, got %v", err)
	}
	// The operation record is durable: a restarted service still replays it.
	store2, err := storage.Open(f.db, fault.New())
	if err != nil {
		t.Fatal(err)
	}
	channels := channel.NewRegistry()
	channels.Register(model.ChannelEmail, f.sink)
	channels.Register(model.ChannelWebhook, f.sink)
	again, err := service.New(store2, channels, f.manual).RetryDelivery("send-incident/42-v1-hook-a", req)
	if err != nil {
		t.Fatal(err)
	}
	if !again.Replayed || again.Delivery.State != first.Delivery.State {
		t.Fatalf("operation record did not survive restart: %#v", again)
	}
}

func TestRetryAfterRetractCancelsAndCompensates(t *testing.T) {
	f := setup(t)
	if err := f.svc.ConfigureTargets("ops", targets()); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Publish(notice()); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Dispatch(context.Background(), 8); err != nil {
		t.Fatal(err)
	}
	rev2 := notice()
	rev2.Revision = 2
	if _, err := f.svc.Publish(rev2); err != nil {
		t.Fatal(err)
	}
	driveDead(t, f, "hook-a")
	if _, err := f.svc.Retract("n-1", "resolved"); err != nil {
		t.Fatal(err)
	}
	res, err := f.svc.RetryDelivery("send-incident/42-v2-hook-a", service.RetryRequest{OperationID: "op-r"})
	if err != nil {
		t.Fatal(err)
	}
	if res.Delivery.State != model.DeliveryCancelled {
		t.Fatalf("retracted source must cancel the dead send, got %s", res.Delivery.State)
	}
	if res.CompensationID != "retract-incident/42-v3-hook-a" {
		t.Fatalf("compensation=%q, want the target's withdrawal compensation", res.CompensationID)
	}
	if _, err := f.svc.Dispatch(context.Background(), 8); err != nil {
		t.Fatal(err)
	}
	snap, _ := f.svc.Snapshot()
	if snap.Deliveries["send-incident/42-v2-hook-a"].State != model.DeliveryCancelled {
		t.Fatal("cancelled delivery left its terminal state")
	}
	for _, r := range snap.Receipts {
		if r.DeliveryID == "send-incident/42-v2-hook-a" && r.State == model.DeliveryDelivered {
			t.Fatal("withdrawn content was sent after the retry")
		}
	}
	if got := strings.Count(outbox(t, f, "hook-a"), `"action":"deliver"`); got != 1 {
		t.Fatalf("hook-a received %d deliveries, want exactly the pre-retraction one", got)
	}
	if got := strings.Count(outbox(t, f, "hook-a"), `"action":"retract"`); got != 1 {
		t.Fatalf("hook-a received %d retractions, want 1", got)
	}
	replay, err := f.svc.RetryDelivery("send-incident/42-v2-hook-a", service.RetryRequest{OperationID: "op-r"})
	if err != nil || !replay.Replayed || replay.Delivery.State != model.DeliveryCancelled || replay.CompensationID != res.CompensationID {
		t.Fatalf("replay of the cancelling retry diverged: %#v err=%v", replay, err)
	}
}

func TestRetryAfterRetractWithoutDeliveryJustCancels(t *testing.T) {
	f := setup(t)
	if err := f.svc.ConfigureTargets("ops", targets()); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Publish(notice()); err != nil {
		t.Fatal(err)
	}
	driveDead(t, f, "hook-a")
	if _, err := f.svc.Retract("n-1", "resolved"); err != nil {
		t.Fatal(err)
	}
	res, err := f.svc.RetryDelivery("send-incident/42-v1-hook-a", service.RetryRequest{OperationID: "op-c"})
	if err != nil {
		t.Fatal(err)
	}
	if res.Delivery.State != model.DeliveryCancelled {
		t.Fatalf("dead send on a retracted source must be cancelled, got %s", res.Delivery.State)
	}
	if res.CompensationID != "" {
		t.Fatalf("target was never delivered, compensation must be empty, got %q", res.CompensationID)
	}
	if _, err := f.svc.Dispatch(context.Background(), 8); err != nil {
		t.Fatal(err)
	}
	if got := outbox(t, f, "hook-a"); strings.Contains(got, `"action":"deliver"`) {
		t.Fatal("withdrawn content was sent to a target that had died before the retraction")
	}
}

func TestRetryDeadRetractionReopensCompensation(t *testing.T) {
	f := setup(t)
	if err := f.svc.ConfigureTargets("ops", targets()); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Publish(notice()); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Dispatch(context.Background(), 8); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Retract("n-1", "resolved"); err != nil {
		t.Fatal(err)
	}
	driveDead(t, f, "hook-a")
	snap, _ := f.svc.Snapshot()
	if snap.Deliveries["retract-incident/42-v2-hook-a"].State != model.DeliveryDead {
		t.Fatalf("retraction did not die: %#v", snap.Deliveries["retract-incident/42-v2-hook-a"])
	}
	res, err := f.svc.RetryDelivery("retract-incident/42-v2-hook-a", service.RetryRequest{OperationID: "op-x"})
	if err != nil {
		t.Fatal(err)
	}
	if res.Delivery.State != model.DeliveryRetracting || res.Delivery.Supersedes == "" {
		t.Fatalf("dead retraction must reopen as compensation, got %#v", res.Delivery)
	}
	if _, err := f.svc.Dispatch(context.Background(), 8); err != nil {
		t.Fatal(err)
	}
	snap, _ = f.svc.Snapshot()
	if snap.Deliveries["retract-incident/42-v2-hook-a"].State != model.DeliveryRetracted {
		t.Fatal("compensation did not complete")
	}
	found := false
	for _, r := range snap.Receipts {
		if r.TargetID == "hook-a" && r.State == model.DeliveryRetracted && r.RetractsReceipt != "" {
			found = true
		}
	}
	if !found {
		t.Fatal("no retraction receipt linked to the original delivery")
	}
	if issues, err := f.svc.Audit(); err != nil || len(issues) != 0 {
		t.Fatalf("audit after compensation: issues=%v err=%v", issues, err)
	}
}
