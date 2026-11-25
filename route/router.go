package route

import (
	"fmt"
	"sort"

	"outletbus/model"
)

type Decision struct {
	Target     model.Target
	Suppressed bool
	Reason     string
}

type Router struct{}

func New() *Router { return &Router{} }

func (r *Router) Resolve(notice model.SourceNotice, targets []model.Target) ([]Decision, error) {
	requested := map[model.ChannelKind]bool{}
	for _, kind := range notice.RequestedKinds {
		requested[kind] = true
	}
	seen := map[string]bool{}
	decisions := make([]Decision, 0, len(targets))
	for _, target := range targets {
		if target.ID == "" || target.Address == "" {
			return nil, fmt.Errorf("target id and address are required")
		}
		if seen[target.ID] {
			return nil, fmt.Errorf("duplicate target %s", target.ID)
		}
		seen[target.ID] = true
		d := Decision{Target: target}
		switch {
		case !target.Enabled:
			d.Suppressed, d.Reason = true, "target-disabled"
		case notice.Priority < target.MinLevel:
			d.Suppressed, d.Reason = true, "below-target-minimum"
		case len(requested) > 0 && !requested[target.Kind]:
			d.Suppressed, d.Reason = true, "channel-not-requested"
		}
		decisions = append(decisions, d)
	}
	sort.Slice(decisions, func(i, j int) bool { return decisions[i].Target.ID < decisions[j].Target.ID })
	return decisions, nil
}
