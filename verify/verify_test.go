// Package verify_test holds end-to-end acceptance checks for per-source
// retraction in aggregates. It is intentionally a separate package so its
// identifiers cannot collide with task test patches dropped into other
// packages.
package verify_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"outletbus/api"
	"outletbus/channel"
	"outletbus/clock"
	"outletbus/fault"
	"outletbus/model"
	"outletbus/retract"
	"outletbus/service"
	"outletbus/storage"
)

const (
	vKey      = "agg/7"
	vAudience = "ops"
	tMail     = "mail-zh"
	tHook     = "hook-en"
)

var vBase = time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)

type env struct {
	t      *testing.T
	root   string
	db     string
	outbox string
	sink   *channel.FileSink
	manual *clock.Manual
	svc    *service.Service
}

func newEnv(t *testing.T) *env {
	t.Helper()
	root := t.TempDir()
	e := &env{
		t:      t,
		root:   root,
		db:     filepath.Join(root, "state.json"),
		outbox: filepath.Join(root, "outbox"),
		sink:   channel.NewFileSink(filepath.Join(root, "outbox")),
		manual: clock.NewManual(vBase),
	}
	store, err := storage.Open(e.db, fault.New())
	if err != nil {
		t.Fatal(err)
	}
	e.svc = service.New(store, e.registry(), e.manual)
	return e
}

func (e *env) registry() *channel.Registry {
	regs := channel.NewRegistry()
	regs.Register(model.ChannelEmail, e.sink)
	regs.Register(model.ChannelWebhook, e.sink)
	regs.Register(model.ChannelInbox, e.sink)
	return regs
}

// restart opens the same durable store with a fresh Service, reusing the
// same file sink (idempotency markers live in the JSONL files).
func (e *env) restart() *service.Service {
	e.t.Helper()
	store, err := storage.Open(e.db, fault.New())
	if err != nil {
		e.t.Fatal(err)
	}
	return service.New(store, e.registry(), e.manual)
}

func (e *env) configure() {
	e.t.Helper()
	targets := []model.Target{
		{ID: tMail, Kind: model.ChannelEmail, Address: "mail@example.test", Locale: "zh", Enabled: true},
		{ID: tHook, Kind: model.ChannelWebhook, Address: "http://127.0.0.1.invalid/hook", Locale: "en", Enabled: true},
	}
	if err := e.svc.ConfigureTargets(vAudience, targets); err != nil {
		e.t.Fatal(err)
	}
}

func srcOne() model.SourceNotice {
	return model.SourceNotice{
		ID: "src-1", AggregateKey: vKey, Revision: 1, Audience: vAudience, Priority: 5,
		Locales: map[string]model.Content{
			"en": {Subject: "Original EN one", Body: "body-one-en"},
			"zh": {Subject: "原始中文一", Body: "正文一"},
		},
		Media:      map[string]string{"card": "card://agg7/one"},
		OccurredAt: vBase.Add(-time.Minute),
		State:      model.NoticeOpen,
	}
}

func srcTwo() model.SourceNotice {
	return model.SourceNotice{
		ID: "src-2", AggregateKey: vKey, Revision: 1, Audience: vAudience, Priority: 5,
		Locales: map[string]model.Content{
			"en": {Subject: "Overwritten EN two", Body: "body-two-en"},
			"fr": {Subject: "Alerte deux", Body: "corps-deux"},
		},
		Media:      map[string]string{"video": "video://agg7/two"},
		OccurredAt: vBase,
		State:      model.NoticeOpen,
	}
}

func srcOneRev2() model.SourceNotice {
	n := srcOne()
	n.Revision = 2
	n.OccurredAt = vBase.Add(2 * time.Minute)
	n.Locales = map[string]model.Content{
		"en": {Subject: "Original EN revised", Body: "body-one-en-r2"},
		"zh": {Subject: "原始中文一修订", Body: "正文一修订"},
	}
	n.Media = map[string]string{"card": "card://agg7/one-r2", "clip": "clip://agg7/one"}
	return n
}

func (e *env) dispatch() int {
	e.t.Helper()
	n, err := e.svc.Dispatch(context.Background(), 16)
	if err != nil {
		e.t.Fatalf("dispatch: %v", err)
	}
	return n
}

func (e *env) snap() model.Snapshot {
	e.t.Helper()
	s, err := e.svc.Snapshot()
	if err != nil {
		e.t.Fatal(err)
	}
	return s
}

type sinkRecord struct {
	Action      string        `json:"action"`
	Idempotency string        `json:"idempotency"`
	Reason      string        `json:"reason"`
	Payload     sinkPayload   `json:"payload"`
	Receipt     model.Receipt `json:"receipt"`
	At          time.Time     `json:"at"`
}

type sinkPayload struct {
	Version int64             `json:"version"`
	Locale  string            `json:"locale"`
	Subject string            `json:"subject"`
	Body    string            `json:"body"`
	Media   map[string]string `json:"media"`
	Digest  string            `json:"digest"`
}

func (e *env) records(target string) []sinkRecord {
	e.t.Helper()
	data, err := os.ReadFile(filepath.Join(e.outbox, target+".jsonl"))
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		e.t.Fatal(err)
	}
	out := []sinkRecord{}
	for _, line := range bytes.Split(data, []byte{'\n'}) {
		line = bytes.TrimSpace(line)
		if len(line) == 0 {
			continue
		}
		var rec sinkRecord
		if err := json.Unmarshal(line, &rec); err != nil {
			e.t.Fatalf("parse sink record: %v: %s", err, line)
		}
		out = append(out, rec)
	}
	return out
}

func deliveryID(verb string, version int64, target string) string {
	return fmt.Sprintf("%s-%s-v%d-%s", verb, vKey, version, target)
}

// TestVerifyPartialRetractRecomputesAndCorrects covers clauses 1 and 2 in
// the canonical happy path: both sources were fully delivered before the
// second source is withdrawn.
func TestVerifyPartialRetractRecomputesAndCorrects(t *testing.T) {
	e := newEnv(t)
	e.configure()

	if _, err := e.svc.Publish(srcOne()); err != nil {
		t.Fatal(err)
	}
	if n := e.dispatch(); n != 2 {
		t.Fatalf("v1 dispatch processed=%d want 2", n)
	}
	if _, err := e.svc.Publish(srcTwo()); err != nil {
		t.Fatal(err)
	}
	if n := e.dispatch(); n != 2 {
		t.Fatalf("v2 dispatch processed=%d want 2", n)
	}

	agg, err := e.svc.Retract("src-2", "source-withdrawn")
	if err != nil {
		t.Fatal(err)
	}
	if agg.Version != 3 || agg.Retracted {
		t.Fatalf("partial retract aggregate=%+v", agg)
	}
	if !reflect.DeepEqual(agg.RetractedNoticeIDs, []string{"src-2"}) {
		t.Fatalf("retracted ids=%v", agg.RetractedNoticeIDs)
	}
	// Locales are re-decided from the remaining source's latest revision:
	// the key src-2 overwrote (en) reverts to src-1; src-2-only fr vanishes;
	// src-1-only zh survives.
	if got := agg.Locales["en"].Subject; got != "Original EN one" {
		t.Fatalf("en not restored from remaining source: %q", got)
	}
	if got := agg.Locales["zh"].Body; got != "正文一" {
		t.Fatalf("zh contribution lost: %q", got)
	}
	if _, ok := agg.Locales["fr"]; ok {
		t.Fatal("retracted source-only locale fr still present")
	}
	if got := agg.Media["card"]; got != "card://agg7/one" {
		t.Fatalf("remaining media lost: %q", got)
	}
	if _, ok := agg.Media["video"]; ok {
		t.Fatal("retracted source media still present")
	}

	snap := e.snap()
	for _, target := range []string{tMail, tHook} {
		cid := deliveryID("send", 3, target)
		d, ok := snap.Deliveries[cid]
		if !ok {
			t.Fatalf("correction delivery %s missing", cid)
		}
		if d.State != model.DeliveryQueued {
			t.Fatalf("correction %s state=%s", cid, d.State)
		}
		if d.CorrectsReceipt == "" {
			t.Fatalf("correction %s lacks CorrectsReceipt linkage", cid)
		}
		origin, ok := snap.Receipts[d.CorrectsReceipt]
		if !ok || origin.State != model.DeliveryDelivered || origin.AggregateVersion != 2 {
			t.Fatalf("correction linkage points at wrong receipt: %+v ok=%v", origin, ok)
		}
		if d.Payload.Version != 3 || d.Payload.Digest == "" {
			t.Fatalf("correction payload incomplete: %+v", d.Payload)
		}
	}
	if d := snap.Deliveries[deliveryID("send", 3, tMail)]; d.Payload.Locale != "zh" || d.Payload.Subject != "原始中文一" {
		t.Fatalf("mail correction rendered wrong locale/content: %+v", d.Payload)
	}
	if d := snap.Deliveries[deliveryID("send", 3, tHook)]; d.Payload.Locale != "en" || d.Payload.Subject != "Original EN one" {
		t.Fatalf("hook correction rendered wrong locale/content: %+v", d.Payload)
	}
	for id, d := range snap.Deliveries {
		if strings.HasPrefix(id, "retract-"+vKey+"-v3-") {
			t.Fatalf("partial retract must not create withdrawal delivery: %s", id)
		}
		_ = d
	}

	// Drain corrections.
	if n := e.dispatch(); n != 2 {
		t.Fatalf("correction dispatch processed=%d want 2", n)
	}
	snap = e.snap()
	for _, target := range []string{tMail, tHook} {
		cid := deliveryID("send", 3, target)
		d := snap.Deliveries[cid]
		if d.State != model.DeliveryDelivered {
			t.Fatalf("correction %s state=%s", cid, d.State)
		}
		var corrReceipt *model.Receipt
		for _, r := range snap.Receipts {
			if r.DeliveryID == cid && r.State == model.DeliveryDelivered {
				rc := r
				corrReceipt = &rc
			}
		}
		if corrReceipt == nil {
			t.Fatalf("correction %s has no delivered receipt", cid)
		}
		if corrReceipt.CorrectsReceipt != d.CorrectsReceipt || d.CorrectsReceipt == "" {
			t.Fatalf("correction receipt %s linkage=%q delivery linkage=%q", cid, corrReceipt.CorrectsReceipt, d.CorrectsReceipt)
		}
	}
	for _, r := range snap.Receipts {
		if r.AggregateKey == vKey && r.State == model.DeliveryRetracted {
			t.Fatalf("partial retract produced a retracted receipt: %+v", r)
		}
	}
	if issues, err := e.svc.Audit(); err != nil {
		t.Fatal(err)
	} else if len(issues) != 0 {
		t.Fatalf("audit reported issues after correction flow: %+v", issues)
	}

	// The hook target saw the contaminated v2 English ("Overwritten EN two")
	// and must now see the corrected v3 English from the remaining source;
	// no retract action was ever written.
	hookRecs := e.records(tHook)
	var sawV2, sawV3Correction, sawRetract bool
	for _, rec := range hookRecs {
		switch rec.Idempotency {
		case deliveryID("send", 2, tHook):
			sawV2 = true
			if rec.Payload.Subject != "Overwritten EN two" {
				t.Fatalf("v2 hook record unexpected subject %q", rec.Payload.Subject)
			}
		case deliveryID("send", 3, tHook):
			sawV3Correction = true
			if rec.Action != "deliver" || rec.Payload.Subject != "Original EN one" {
				t.Fatalf("correction sink record wrong: %+v", rec)
			}
		}
		if rec.Action == "retract" {
			sawRetract = true
		}
	}
	if !sawV2 || !sawV3Correction || sawRetract {
		t.Fatalf("hook records v2=%v v3=%v retract=%v: %+v", sawV2, sawV3Correction, sawRetract, hookRecs)
	}
	mailRecs := e.records(tMail)
	for _, rec := range mailRecs {
		if rec.Idempotency == deliveryID("send", 3, tMail) && rec.Payload.Subject != "原始中文一" {
			t.Fatalf("mail correction content wrong: %+v", rec.Payload)
		}
		if rec.Action == "retract" {
			t.Fatal("mail target received retraction during partial retract")
		}
	}
}

// TestVerifyStaleUndeliveredVersionCancelledBeforeCorrection covers clause 3
// for both queued and retry-shaped old deliveries.
func TestVerifyStaleUndeliveredVersionCancelledBeforeCorrection(t *testing.T) {
	e := newEnv(t)
	e.configure()
	if _, err := e.svc.Publish(srcOne()); err != nil {
		t.Fatal(err)
	}
	if n := e.dispatch(); n != 2 {
		t.Fatalf("v1 dispatch=%d", n)
	}

	// Case A: second revision batch is still fully queued when src-2 is
	// withdrawn.
	if _, err := e.svc.Publish(srcTwo()); err != nil {
		t.Fatal(err)
	}
	if _, err := e.svc.Retract("src-2", "withdrawn"); err != nil {
		t.Fatal(err)
	}
	snap := e.snap()
	for _, target := range []string{tMail, tHook} {
		old := snap.Deliveries[deliveryID("send", 2, target)]
		if old.State != model.DeliveryCancelled {
			t.Fatalf("stale v2 %s state=%s want cancelled", target, old.State)
		}
		corr := snap.Deliveries[deliveryID("send", 3, target)]
		if corr.State != model.DeliveryQueued {
			t.Fatalf("correction %s state=%s", target, corr.State)
		}
	}
	if n := e.dispatch(); n != 2 {
		t.Fatalf("correction dispatch=%d want 2", n)
	}
	if n := e.dispatch(); n != 0 {
		t.Fatalf("idle dispatch=%d want 0", n)
	}
	for _, target := range []string{tMail, tHook} {
		for _, rec := range e.records(target) {
			if strings.Contains(rec.Idempotency, "-v2-") {
				t.Fatalf("stale v2 delivery reached sink for %s: %s", target, rec.Idempotency)
			}
		}
	}

	// Case B: one target's v2 delivery is in retry (controlled sink failure)
	// when the source is withdrawn; cancellation must still prevent the old
	// version from ever being sent.
	e2 := newEnv(t)
	e2.configure()
	if _, err := e2.svc.Publish(srcOne()); err != nil {
		t.Fatal(err)
	}
	if n := e2.dispatch(); n != 2 {
		t.Fatalf("v1 dispatch=%d", n)
	}
	e2.sink.Fail(tHook, 1)
	if _, err := e2.svc.Publish(srcTwo()); err != nil {
		t.Fatal(err)
	}
	if n := e2.dispatch(); n != 1 {
		t.Fatalf("v2 dispatch with one failure processed=%d want 1", n)
	}
	snap = e2.snap()
	if d := snap.Deliveries[deliveryID("send", 2, tHook)]; d.State != model.DeliveryRetry {
		t.Fatalf("hook v2 should be retry, got %s", d.State)
	}
	if _, err := e2.svc.Retract("src-2", "withdrawn"); err != nil {
		t.Fatal(err)
	}
	snap = e2.snap()
	if d := snap.Deliveries[deliveryID("send", 2, tHook)]; d.State != model.DeliveryCancelled {
		t.Fatalf("retry-shaped stale v2 state=%s want cancelled", d.State)
	}
	e2.manual.Advance(2 * time.Second)
	if n := e2.dispatch(); n != 2 {
		t.Fatalf("post-retract dispatch=%d want 2 corrections", n)
	}
	for _, rec := range e2.records(tHook) {
		if strings.Contains(rec.Idempotency, "-v2-") {
			t.Fatalf("failed-then-cancelled v2 reached sink: %s", rec.Idempotency)
		}
	}
	hookRecs := e2.records(tHook)
	var hasV3 bool
	for _, rec := range hookRecs {
		if rec.Idempotency == deliveryID("send", 3, tHook) {
			hasV3 = true
			if rec.Payload.Subject != "Original EN one" {
				t.Fatalf("v3 content=%q", rec.Payload.Subject)
			}
		}
	}
	if !hasV3 {
		t.Fatalf("hook did not receive correction: %+v", hookRecs)
	}
}

// TestVerifyLastRemainingSourceWithdraws verifies that once no active source
// remains the plan switches to linked retractions against the latest
// delivered (correction) receipts.
func TestVerifyLastRemainingSourceWithdraws(t *testing.T) {
	e := newEnv(t)
	e.configure()
	if _, err := e.svc.Publish(srcOne()); err != nil {
		t.Fatal(err)
	}
	e.dispatch()
	if _, err := e.svc.Publish(srcTwo()); err != nil {
		t.Fatal(err)
	}
	e.dispatch()
	if _, err := e.svc.Retract("src-2", "remove-two"); err != nil {
		t.Fatal(err)
	}
	e.dispatch() // corrections v3 delivered
	if _, err := e.svc.Publish(srcOneRev2()); err != nil {
		t.Fatal(err)
	}
	if n := e.dispatch(); n != 2 {
		t.Fatalf("src-1 rev2 dispatch=%d want 2", n)
	}
	agg, err := e.svc.Retract("src-1", "remove-one")
	if err != nil {
		t.Fatal(err)
	}
	if !agg.Retracted || agg.Version != 5 || len(agg.Locales) != 0 {
		t.Fatalf("final aggregate=%+v", agg)
	}
	if !reflect.DeepEqual(agg.RetractedNoticeIDs, []string{"src-1", "src-2"}) {
		t.Fatalf("retracted ids order=%v", agg.RetractedNoticeIDs)
	}
	snap := e.snap()
	for _, target := range []string{tMail, tHook} {
		rid := deliveryID("retract", 5, target)
		d, ok := snap.Deliveries[rid]
		if !ok || d.State != model.DeliveryRetracting {
			t.Fatalf("retract delivery %s missing/state=%+v", rid, d)
		}
		latestV4 := latestDeliveredReceipt(snap, target, 4)
		if d.Supersedes != latestV4.ID {
			t.Fatalf("retract %s supersedes=%s want latest v4 receipt %s", rid, d.Supersedes, latestV4.ID)
		}
	}
	if n := e.dispatch(); n != 2 {
		t.Fatalf("retraction dispatch=%d want 2", n)
	}
	snap = e.snap()
	for _, target := range []string{tMail, tHook} {
		rid := deliveryID("retract", 5, target)
		if d := snap.Deliveries[rid]; d.State != model.DeliveryRetracted {
			t.Fatalf("retract delivery %s state=%s", rid, d.State)
		}
		var rr *model.Receipt
		for id, r := range snap.Receipts {
			if r.DeliveryID == rid && r.State == model.DeliveryRetracted {
				rc := r
				rr = &rc
				_ = id
			}
		}
		if rr == nil || rr.RetractsReceipt == "" {
			t.Fatalf("retraction receipt for %s missing linkage", target)
		}
		origin := snap.Receipts[rr.RetractsReceipt]
		if origin.ID == "" || origin.AggregateVersion != 4 {
			t.Fatalf("retraction links to wrong receipt: %+v", origin)
		}
		recs := e.records(target)
		var retractRec *sinkRecord
		for i := range recs {
			if recs[i].Idempotency == rid && recs[i].Action == "retract" {
				retractRec = &recs[i]
			}
		}
		if retractRec == nil || retractRec.Receipt.ID != rr.RetractsReceipt {
			t.Fatalf("sink retract record does not carry origin receipt: %+v", retractRec)
		}
	}
}

func latestDeliveredReceipt(snap model.Snapshot, target string, version int64) model.Receipt {
	var best model.Receipt
	found := false
	for _, r := range snap.Receipts {
		if r.TargetID != target || r.State != model.DeliveryDelivered || r.AggregateVersion != version {
			continue
		}
		if !found || r.CommittedAt.After(best.CommittedAt) {
			best = r
			found = true
		}
	}
	return best
}

// TestVerifyDuplicateRetractIsIdempotent ensures a retract retry after a
// committed response loss does not create a second plan or bump versions.
func TestVerifyDuplicateRetractIsIdempotent(t *testing.T) {
	e := newEnv(t)
	e.configure()
	if _, err := e.svc.Publish(srcOne()); err != nil {
		t.Fatal(err)
	}
	e.dispatch()
	if _, err := e.svc.Publish(srcTwo()); err != nil {
		t.Fatal(err)
	}
	e.dispatch()
	first, err := e.svc.Retract("src-2", "x")
	if err != nil {
		t.Fatal(err)
	}
	second, err := e.svc.Retract("src-2", "x")
	if err != nil {
		t.Fatal(err)
	}
	if second.Version != first.Version || second.Retracted != first.Retracted {
		t.Fatalf("duplicate retract changed aggregate: first=%+v second=%+v", first, second)
	}
	snap := e.snap()
	retractEvents := 0
	for _, ev := range snap.History {
		if ev.Kind == "notice-retracted" && ev.NoticeID == "src-2" {
			retractEvents++
		}
	}
	if retractEvents != 1 {
		t.Fatalf("want exactly one retract history event, got %d", retractEvents)
	}
	corrCount := 0
	for id := range snap.Deliveries {
		if strings.HasPrefix(id, deliveryID("send", 3, "")) {
			corrCount++
		}
	}
	if corrCount != 2 {
		t.Fatalf("correction deliveries=%d want 2", corrCount)
	}
	if n := e.dispatch(); n != 2 {
		t.Fatalf("dispatch=%d want 2", n)
	}
}

// TestVerifyRestartRecomputeMatchesFullReplay runs the same script twice:
// once with a process restart immediately after the partial retract (before
// corrections are dispatched), once without. Final durable snapshots and
// sink action sequences must be identical.
func TestVerifyRestartRecomputeMatchesFullReplay(t *testing.T) {
	run := func(t *testing.T, restartMid bool) (model.Snapshot, map[string][]sinkRecord) {
		e := newEnv(t)
		e.configure()
		mustPublish(t, e, srcOne())
		if n := e.dispatch(); n != 2 {
			t.Fatalf("v1 dispatch=%d", n)
		}
		mustPublish(t, e, srcTwo())
		if n := e.dispatch(); n != 2 {
			t.Fatalf("v2 dispatch=%d", n)
		}
		if _, err := e.svc.Retract("src-2", "withdrawn"); err != nil {
			t.Fatal(err)
		}
		if restartMid {
			e.svc = e.restart()
		}
		if n := e.dispatch(); n != 2 { // v3 corrections
			t.Fatalf("correction dispatch=%d", n)
		}
		mustPublish(t, e, srcOneRev2())
		if n := e.dispatch(); n != 2 { // v4 revisions
			t.Fatalf("rev2 dispatch=%d", n)
		}
		if _, err := e.svc.Retract("src-1", "final"); err != nil {
			t.Fatal(err)
		}
		if n := e.dispatch(); n != 2 { // v5 retractions
			t.Fatalf("final retract dispatch=%d", n)
		}
		snap := e.snap()
		recs := map[string][]sinkRecord{}
		for _, target := range []string{tMail, tHook} {
			recs[target] = e.records(target)
		}
		return snap, recs
	}

	snapA, recsA := run(t, true)
	snapB, recsB := run(t, false)

	if !reflect.DeepEqual(snapA, snapB) {
		diff := diffSnapshots(snapA, snapB)
		t.Fatalf("restarted snapshot differs from full replay:\n%s", diff)
	}
	for _, target := range []string{tMail, tHook} {
		seqA := recordSignature(recsA[target])
		seqB := recordSignature(recsB[target])
		if !reflect.DeepEqual(seqA, seqB) {
			t.Fatalf("sink sequence mismatch for %s:\nA=%v\nB=%v", target, seqA, seqB)
		}
	}
}

func mustPublish(t *testing.T, e *env, n model.SourceNotice) {
	t.Helper()
	if _, err := e.svc.Publish(n); err != nil {
		t.Fatalf("publish %s: %v", n.ID, err)
	}
}

type recSig struct {
	Action      string
	Idempotency string
	Subject     string
	Version     int64
	ReceiptID   string
}

func recordSignature(recs []sinkRecord) []recSig {
	out := make([]recSig, 0, len(recs))
	for _, r := range recs {
		out = append(out, recSig{Action: r.Action, Idempotency: r.Idempotency, Subject: r.Payload.Subject, Version: r.Payload.Version, ReceiptID: r.Receipt.ID})
	}
	return out
}

func diffSnapshots(a, b model.Snapshot) string {
	var sb strings.Builder
	if !reflect.DeepEqual(a.Aggregates, b.Aggregates) {
		sb.WriteString(fmt.Sprintf("aggregates A=%#v\nB=%#v\n", a.Aggregates, b.Aggregates))
	}
	if !reflect.DeepEqual(a.Deliveries, b.Deliveries) {
		sb.WriteString(fmt.Sprintf("deliveries A=%#v\nB=%#v\n", a.Deliveries, b.Deliveries))
	}
	if !reflect.DeepEqual(a.Receipts, b.Receipts) {
		sb.WriteString(fmt.Sprintf("receipts A=%#v\nB=%#v\n", a.Receipts, b.Receipts))
	}
	if !reflect.DeepEqual(a.History, b.History) {
		sb.WriteString(fmt.Sprintf("history A=%#v\nB=%#v\n", a.History, b.History))
	}
	if sb.Len() == 0 {
		sb.WriteString("snapshots differ but no top-level map diff isolated")
	}
	return sb.String()
}

// TestVerifyPlannerModesDirectly exercises the pure planner contract.
func TestVerifyPlannerModesDirectly(t *testing.T) {
	now := vBase
	snap := model.NewSnapshot()
	agg := model.Aggregate{Key: vKey, Version: 3, Locales: map[string]model.Content{"en": {Subject: "ok"}}}
	target := model.Target{ID: tMail, Kind: model.ChannelEmail, Address: "a", Locale: "en", Enabled: true}
	snap.Deliveries["send-"+vKey+"-v2-"+tMail] = model.Delivery{ID: "send-" + vKey + "-v2-" + tMail, Target: target, State: model.DeliveryDelivered}
	snap.Receipts["rcpt-old"] = model.Receipt{ID: "rcpt-old", DeliveryID: "send-" + vKey + "-v2-" + tMail, AggregateKey: vKey, AggregateVersion: 2, TargetID: tMail, State: model.DeliveryDelivered, CommittedAt: now}
	snap.Deliveries["send-"+vKey+"-v2-"+tHook] = model.Delivery{ID: "send-" + vKey + "-v2-" + tHook, Target: model.Target{ID: tHook}, State: model.DeliveryQueued, AggregateKey: vKey}

	plan, err := retract.BuildSource(snap, agg, now, func(a model.Aggregate, tg model.Target) (model.Payload, error) {
		p := model.Payload{AggregateKey: a.Key, Version: a.Version, Locale: "en", Subject: a.Locales["en"].Subject, Body: a.Locales["en"].Body}
		p.Digest = p.ComputeDigest()
		return p, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if plan.Mode != retract.ModeCorrect || len(plan.Correct) != 1 {
		t.Fatalf("correction plan=%+v", plan)
	}
	if len(plan.Cancel) != 1 || plan.Cancel[0] != "send-"+vKey+"-v2-"+tHook {
		t.Fatalf("cancel plan=%v", plan.Cancel)
	}
	if plan.Correct[0].ID != deliveryID("send", 3, tMail) || plan.Correct[0].CorrectsReceipt != "rcpt-old" {
		t.Fatalf("correction delivery=%+v", plan.Correct[0])
	}

	// The preserved Build signature is mode-aware too: a non-retracted
	// aggregate with content yields rendered corrections via its built-in
	// locale fallback, and the Corrections alias mirrors Correct.
	smart := retract.Build(snap, agg, "ignored-reason", now)
	if smart.Mode != retract.ModeCorrect || len(smart.Correct) != 1 || len(smart.Corrections) != 1 {
		t.Fatalf("smart Build correction plan=%+v", smart)
	}
	if smart.Correct[0].Payload.Subject != "ok" || smart.Correct[0].Payload.Digest == "" ||
		smart.Correct[0].Payload.Locale != "en" || smart.Corrections[0].ID != smart.Correct[0].ID {
		t.Fatalf("smart Build correction payload/alias wrong: %+v", smart.Correct[0].Payload)
	}

	empty := agg
	empty.Version = 4
	empty.Locales = map[string]model.Content{}
	empty.Retracted = true
	wplan, err := retract.BuildSource(snap, empty, now, nil)
	if err != nil {
		t.Fatal(err)
	}
	if wplan.Mode != retract.ModeWithdraw || len(wplan.Retract) != 1 {
		t.Fatalf("withdraw plan=%+v", wplan)
	}
	if wplan.Retract[0].ID != deliveryID("retract", 4, tMail) || wplan.Retract[0].Supersedes != "rcpt-old" {
		t.Fatalf("retract delivery=%+v", wplan.Retract[0])
	}

	// Legacy Build keeps the whole-withdrawal contract.
	legacy := retract.Build(snap, empty, "r", now)
	if legacy.Mode != retract.ModeWithdraw || len(legacy.Retract) != 1 || len(legacy.Cancel) != 1 {
		t.Fatalf("legacy Build changed contract: %+v", legacy)
	}
}

// TestVerifyHTTPEndToEnd drives the contract over HTTP, including the
// source-scoped retract endpoint and the corrected aggregate in /state.
func TestVerifyHTTPEndToEnd(t *testing.T) {
	e := newEnv(t)
	srv := httptest.NewServer(api.Server{Service: e.svc}.Handler())
	defer srv.Close()

	post := func(path string, body any, want int) map[string]any {
		t.Helper()
		var rdr *bytes.Reader
		if body != nil {
			b, _ := json.Marshal(body)
			rdr = bytes.NewReader(b)
		} else {
			rdr = bytes.NewReader(nil)
		}
		resp, err := http.Post(srv.URL+path, "application/json", rdr)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != want {
			buf := new(bytes.Buffer)
			buf.ReadFrom(resp.Body)
			t.Fatalf("POST %s status=%d want %d body=%s", path, resp.StatusCode, want, buf.String())
		}
		var out map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&out)
		return out
	}

	post("/v1/targets/"+vAudience, []model.Target{
		{ID: tMail, Kind: model.ChannelEmail, Address: "a@x", Locale: "en", Enabled: true},
	}, http.StatusOK)
	post("/v1/notices", srcOne(), http.StatusCreated)
	post("/v1/dispatch", map[string]int{}, http.StatusOK)
	post("/v1/notices", srcTwo(), http.StatusCreated)
	post("/v1/dispatch", map[string]int{}, http.StatusOK)
	reth := post("/v1/notices/src-2/retract", map[string]string{"reason": "http-withdraw"}, http.StatusOK)
	if reth["retracted"] != false {
		t.Fatalf("HTTP retract response retracted=%v want false", reth["retracted"])
	}
	if int64(reth["version"].(float64)) != 3 {
		t.Fatalf("HTTP retract version=%v", reth["version"])
	}
	stateResp, err := http.Get(srv.URL + "/v1/state")
	if err != nil {
		t.Fatal(err)
	}
	defer stateResp.Body.Close()
	var snap model.Snapshot
	if err := json.NewDecoder(stateResp.Body).Decode(&snap); err != nil {
		t.Fatal(err)
	}
	agg := snap.Aggregates[vKey]
	if agg.Retracted || agg.Locales["en"].Subject != "Original EN one" {
		t.Fatalf("HTTP state aggregate wrong: %+v", agg)
	}
	corr := snap.Deliveries[deliveryID("send", 3, tMail)]
	if corr.State != model.DeliveryQueued || corr.Payload.Subject != "Original EN one" {
		t.Fatalf("HTTP correction delivery wrong: %+v", corr)
	}
}
