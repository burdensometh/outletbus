package backoff_test

import (
	"outletbus/backoff"
	"testing"
	"time"
)

func TestStableBoundedJitter(t *testing.T) {
	p := backoff.Policy{Base: time.Second, Maximum: 10 * time.Second, JitterPercent: 10}
	a := p.Delay("d", 4)
	b := p.Delay("d", 4)
	if a != b || a < 7*time.Second || a > 9*time.Second {
		t.Fatalf("delay=%s", a)
	}
	if p.Delay("d", 20) > 11*time.Second {
		t.Fatal("maximum plus jitter exceeded")
	}
}
