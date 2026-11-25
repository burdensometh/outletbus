package route

import (
	"fmt"
	"net/url"
	"outletbus/model"
	"sort"
)

type Capability struct {
	ID          string            `json:"id"`
	Kind        model.ChannelKind `json:"kind"`
	Schemes     []string          `json:"schemes"`
	Idempotent  bool              `json:"idempotent"`
	Retractable bool              `json:"retractable"`
}
type CapabilitySet struct {
	byKind map[model.ChannelKind]Capability
}

func NewCapabilities(values ...Capability) *CapabilitySet {
	c := &CapabilitySet{byKind: map[model.ChannelKind]Capability{}}
	for _, v := range values {
		v.Schemes = append([]string(nil), v.Schemes...)
		sort.Strings(v.Schemes)
		c.byKind[v.Kind] = v
	}
	return c
}
func (c *CapabilitySet) Validate(target model.Target, needRetract bool) (Capability, error) {
	cap, ok := c.byKind[target.Kind]
	if !ok {
		return cap, fmt.Errorf("no capability for %s", target.Kind)
	}
	if needRetract && !cap.Retractable {
		return cap, fmt.Errorf("capability %s cannot retract", cap.ID)
	}
	if len(cap.Schemes) > 0 {
		u, err := url.Parse(target.Address)
		if err != nil {
			return cap, err
		}
		ok = false
		for _, s := range cap.Schemes {
			if u.Scheme == s {
				ok = true
			}
		}
		if !ok {
			return cap, fmt.Errorf("scheme %q not supported by %s", u.Scheme, cap.ID)
		}
	}
	return cap, nil
}
