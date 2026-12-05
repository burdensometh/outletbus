package aggregate_test

import (
	"outletbus/aggregate"
	"outletbus/model"
	"testing"
	"time"
)

func TestRevisionAndFallback(t *testing.T) {
	e := aggregate.New(aggregate.Policy{DefaultLocale: "en"})
	now := time.Now()
	n := model.SourceNotice{ID: "n", AggregateKey: "a", Revision: 1, Locales: map[string]model.Content{"en": {Body: "one"}}, OccurredAt: now}
	a, err := e.Merge(model.Aggregate{}, n, now)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.Merge(a, n, now); err == nil {
		t.Fatal("stale revision accepted")
	}
	c, locale, err := e.Render(a, "fr")
	if err != nil || locale != "en" || c.Body != "one" {
		t.Fatalf("fallback failed: %s %#v %v", locale, c, err)
	}
}

func TestMergeKeepsLatestRevisionPerLocaleAndMediaSlot(t *testing.T) {
	e := aggregate.New(aggregate.Policy{DefaultLocale: "en"})
	now := time.Now()
	agg, err := e.Merge(model.Aggregate{}, model.SourceNotice{ID: "n1", AggregateKey: "k", Revision: 1, Locales: map[string]model.Content{"en": {Body: "en v1"}, "zh": {Body: "zh v1"}}, Media: map[string]string{"card": "c1", "poster": "p1"}}, now)
	if err != nil {
		t.Fatal(err)
	}
	// Only English and "card" change at revision 2; other slots stay at v1.
	agg, err = e.Merge(agg, model.SourceNotice{ID: "n1", AggregateKey: "k", Revision: 2, Locales: map[string]model.Content{"en": {Body: "en v2"}}, Media: map[string]string{"card": "c2"}}, now)
	if err != nil {
		t.Fatal(err)
	}
	if agg.Locales["en"].Body != "en v2" || agg.Locales["zh"].Body != "zh v1" {
		t.Fatalf("locales=%#v", agg.Locales)
	}
	if agg.Media["card"] != "c2" || agg.Media["poster"] != "p1" {
		t.Fatalf("media=%#v", agg.Media)
	}
	// A later revision of another notice that only carries a stale copy of
	// English must not overwrite the newer English slot.
	agg, err = e.Merge(agg, model.SourceNotice{ID: "n2", AggregateKey: "k", Revision: 1, Locales: map[string]model.Content{"en": {Body: "stale"}}, Media: map[string]string{"card": "stale"}}, now)
	if err != nil {
		t.Fatal(err)
	}
	if agg.Locales["en"].Body != "en v2" || agg.Media["card"] != "c2" {
		t.Fatalf("stale merge overwrote newer slot: %#v %#v", agg.Locales, agg.Media)
	}
}
