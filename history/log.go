package history

import (
	"sort"

	"outletbus/model"
)

func Append(s *model.Snapshot, event model.HistoryEvent) model.HistoryEvent {
	s.Sequence++
	event.Sequence = s.Sequence
	s.History = append(s.History, event)
	return event
}
func ForAggregate(s model.Snapshot, key string) []model.HistoryEvent {
	out := []model.HistoryEvent{}
	for _, e := range s.History {
		if e.AggregateKey == key {
			out = append(out, e)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Sequence < out[j].Sequence })
	return out
}
