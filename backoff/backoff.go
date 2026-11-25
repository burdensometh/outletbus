package backoff

import (
	"crypto/sha256"
	"encoding/binary"
	"time"
)

type Policy struct {
	Base          time.Duration
	Maximum       time.Duration
	JitterPercent int
}

func (p Policy) Delay(identity string, attempt int) time.Duration {
	if p.Base <= 0 {
		p.Base = time.Second
	}
	if p.Maximum <= 0 {
		p.Maximum = time.Minute
	}
	if attempt < 1 {
		attempt = 1
	}
	shift := attempt - 1
	if shift > 20 {
		shift = 20
	}
	delay := p.Base * time.Duration(1<<shift)
	if delay > p.Maximum {
		delay = p.Maximum
	}
	if p.JitterPercent <= 0 {
		return delay
	}
	sum := sha256.Sum256([]byte(identity))
	n := int64(binary.BigEndian.Uint64(sum[:8])%uint64(2*p.JitterPercent+1)) - int64(p.JitterPercent)
	delay += time.Duration(int64(delay) * n / 100)
	if delay < 0 {
		return 0
	}
	return delay
}
