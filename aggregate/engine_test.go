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
