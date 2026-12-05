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
	if current.Locales == nil {
		current.Locales = map[string]model.Content{}
	}
	if current.Media == nil {
		current.Media = map[string]string{}
	}
	if current.LocaleSource == nil {
		current.LocaleSource = map[string]model.SourceRef{}
	}
	if current.MediaSource == nil {
		current.MediaSource = map[string]model.SourceRef{}
	}
	if len(current.NoticeIDs) >= e.policy.MaxNotices && current.LatestRevision[notice.ID] == 0 {
		return current, fmt.Errorf("aggregate notice limit reached")
	}
	if current.LatestRevision[notice.ID] == 0 {
		current.NoticeIDs = append(current.NoticeIDs, notice.ID)
		sort.Strings(current.NoticeIDs)
	}
	current.LatestRevision[notice.ID] = notice.Revision
	next := model.SourceRef{NoticeID: notice.ID, Revision: notice.Revision}
	for locale, content := range notice.Locales {
		if next.NewerThan(current.LocaleSource[locale]) {
			current.Locales[locale] = cloneContent(content)
			current.LocaleSource[locale] = next
		}
	}
	for kind, ref := range notice.Media {
		if next.NewerThan(current.MediaSource[kind]) {
			current.Media[kind] = ref
			current.MediaSource[kind] = next
		}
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
