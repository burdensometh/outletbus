package aggregate

import (
	"fmt"
	"sort"
	"time"

	"outletbus/model"
)

type Policy struct {
	DefaultLocale        string
	MaxNotices           int
	SuppressedPriorities map[int]bool
}

type Engine struct{ policy Policy }

func New(policy Policy) *Engine {
	if policy.DefaultLocale == "" {
		policy.DefaultLocale = "en"
	}
	if policy.MaxNotices == 0 {
		policy.MaxNotices = 100
	}
	if policy.SuppressedPriorities == nil {
		policy.SuppressedPriorities = map[int]bool{}
	}
	return &Engine{policy: policy}
}

func (e *Engine) Merge(current model.Aggregate, notice model.SourceNotice, now time.Time) (model.Aggregate, error) {
	if err := notice.Validate(); err != nil {
		return current, err
	}
	if current.Key != "" && current.Key != notice.AggregateKey {
		return current, fmt.Errorf("aggregate key mismatch")
	}
	if old := current.LatestRevision[notice.ID]; old >= notice.Revision {
		return current, fmt.Errorf("stale notice revision: have %d, got %d", old, notice.Revision)
	}
	if current.Key == "" {
		current = model.Aggregate{Key: notice.AggregateKey, LatestRevision: map[string]int64{}, Locales: map[string]model.Content{}, Media: map[string]string{}}
	}
	if len(current.NoticeIDs) >= e.policy.MaxNotices && current.LatestRevision[notice.ID] == 0 {
		return current, fmt.Errorf("aggregate notice limit reached")
	}
	if current.LatestRevision[notice.ID] == 0 {
		current.NoticeIDs = append(current.NoticeIDs, notice.ID)
		sort.Strings(current.NoticeIDs)
	}
	current.LatestRevision[notice.ID] = notice.Revision
	for locale, content := range notice.Locales {
		current.Locales[locale] = cloneContent(content)
	}
	for kind, ref := range notice.Media {
		current.Media[kind] = ref
	}
	current.Version++
	current.UpdatedAt = now.UTC()
	current.Retracted = false
	current.Suppressed = e.policy.SuppressedPriorities[notice.Priority]
	if current.Suppressed {
		current.SuppressionCause = fmt.Sprintf("priority:%d", notice.Priority)
	} else {
		current.SuppressionCause = ""
	}
	return current, nil
}

func (e *Engine) Retract(current model.Aggregate, noticeID, reason string, now time.Time) (model.Aggregate, error) {
	if current.Key == "" || current.LatestRevision[noticeID] == 0 {
		return current, fmt.Errorf("notice is not part of aggregate")
	}
	if current.Retracted {
		return current, nil
	}
	current.Version++
	current.Retracted = true
	current.Suppressed = true
	current.SuppressionCause = "retracted:" + reason
	current.UpdatedAt = now.UTC()
	return current, nil
}

// Recompose rebuilds the merged payload of an aggregate after one source
// notice was withdrawn. Only the latest revision of each still-active source
// contributes; active sources must be supplied in acceptance order
// (oldest latest-revision first) so overlapping locale/media keys resolve
// with the same last-writer-wins rule as incremental Merge.
//
// Bookkeeping carried on current (membership and per-source revisions) is
// preserved, the aggregate version is bumped by one, and the merged
// Locales/Media maps are rebuilt from scratch: keys owned solely by the
// withdrawn source disappear, while keys it had overwritten revert to the
// value decided by the remaining sources' latest revisions. When no active
// source contributes renderable content the aggregate becomes fully
// retracted and the withdrawal cause is recorded.
func (e *Engine) Recompose(current model.Aggregate, active []model.SourceNotice, reason string, now time.Time) (model.Aggregate, error) {
	if current.Key == "" {
		return current, fmt.Errorf("aggregate has no key")
	}
	next := current
	next.Version = current.Version + 1
	next.Locales = map[string]model.Content{}
	next.Media = map[string]string{}
	if next.LatestRevision == nil {
		next.LatestRevision = map[string]int64{}
	}
	for _, notice := range active {
		if notice.AggregateKey != current.Key {
			return current, fmt.Errorf("aggregate key mismatch")
		}
		if err := notice.Validate(); err != nil {
			return current, err
		}
		next.LatestRevision[notice.ID] = notice.Revision
		for locale, content := range notice.Locales {
			next.Locales[locale] = cloneContent(content)
		}
		for kind, ref := range notice.Media {
			next.Media[kind] = ref
		}
		next.Suppressed = e.policy.SuppressedPriorities[notice.Priority]
		if next.Suppressed {
			next.SuppressionCause = fmt.Sprintf("priority:%d", notice.Priority)
		} else {
			next.SuppressionCause = ""
		}
	}
	next.UpdatedAt = now.UTC()
	if len(next.Locales) == 0 {
		next.Retracted = true
		next.Suppressed = true
		next.SuppressionCause = "retracted:" + reason
	} else {
		next.Retracted = false
	}
	return next, nil
}

func (e *Engine) Render(a model.Aggregate, locale string) (model.Content, string, error) {
	if a.Retracted {
		return model.Content{}, "", fmt.Errorf("aggregate is retracted")
	}
	if content, ok := a.Locales[locale]; ok {
		return cloneContent(content), locale, nil
	}
	if content, ok := a.Locales[e.policy.DefaultLocale]; ok {
		return cloneContent(content), e.policy.DefaultLocale, nil
	}
	keys := make([]string, 0, len(a.Locales))
	for key := range a.Locales {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	if len(keys) == 0 {
		return model.Content{}, "", fmt.Errorf("aggregate has no payload")
	}
	return cloneContent(a.Locales[keys[0]]), keys[0], nil
}

func cloneContent(c model.Content) model.Content {
	out := c
	out.Fields = map[string]string{}
	for k, v := range c.Fields {
		out.Fields[k] = v
	}
	return out
}
