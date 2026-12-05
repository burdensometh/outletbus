package model

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"
	"time"
)

type NoticeState string

const (
	NoticeOpen      NoticeState = "open"
	NoticeRetracted NoticeState = "retracted"
)

type DeliveryState string

const (
	DeliveryQueued     DeliveryState = "queued"
	DeliveryLeased     DeliveryState = "leased"
	DeliveryDelivered  DeliveryState = "delivered"
	DeliveryRetry      DeliveryState = "retry"
	DeliverySuppressed DeliveryState = "suppressed"
	DeliveryCancelled  DeliveryState = "cancelled"
	DeliveryRetracting DeliveryState = "retracting"
	DeliveryRetracted  DeliveryState = "retracted"
	DeliveryDead       DeliveryState = "dead"
)

type ChannelKind string

const (
	ChannelEmail   ChannelKind = "email"
	ChannelWebhook ChannelKind = "webhook"
	ChannelInbox   ChannelKind = "inbox"
)

// Cause 是一次抑制裁决中命中的单条规则事实。Hard 为 true 表示硬禁止，
// 只能由新通知的新裁决解除；Hard 为 false 表示可过期静默，ExpiresAt 到期失效。
type Cause struct {
	Code      string    `json:"code"`
	RuleID    string    `json:"rule_id,omitempty"`
	Detail    string    `json:"detail"`
	ExpiresAt time.Time `json:"expires_at,omitempty"`
	Hard      bool      `json:"hard"`
}

// Silence 是一条可过期静默规则。空 TargetID 表示对前缀下所有目标生效。
type Silence struct {
	ID              string    `json:"id"`
	AggregatePrefix string    `json:"aggregate_prefix"`
	TargetID        string    `json:"target_id,omitempty"`
	Until           time.Time `json:"until"`
	Reason          string    `json:"reason"`
}

// RuleSet 是带版本的抑制规则集。版本只随规则更新单调递增，历史裁决
// 持久化自己命中时的规则版本与原因快照，规则更新不改写历史裁决。
type RuleSet struct {
	Version      int64         `json:"version"`
	Severity     SeverityRule  `json:"severity"`
	Silences     []Silence     `json:"silences,omitempty"`
	BlockedKinds []ChannelKind `json:"blocked_kinds,omitempty"`
	UpdatedAt    time.Time     `json:"updated_at,omitempty"`
}

type SeverityRule struct {
	Minimum int `json:"minimum"`
}

// NoticeFacts 是裁决时刻所用通知事实的快照。
type NoticeFacts struct {
	NoticeID       string        `json:"notice_id"`
	AggregateKey   string        `json:"aggregate_key"`
	Revision       int64         `json:"revision"`
	Priority       int           `json:"priority"`
	RequestedKinds []ChannelKind `json:"requested_kinds,omitempty"`
	OccurredAt     time.Time     `json:"occurred_at"`
}

// Verdict 是针对单条 delivery 的不可变版本化抑制裁决。
// 它记录命中的全部规则、裁决所用的通知与目标事实，以及静默到期后的放行轨迹。
// 裁决一经写入不再改写；放行只追加 ReleasedAt/ReleaseReason，原因列表保持原样。
type Verdict struct {
	ID             string      `json:"id"`
	DeliveryID     string      `json:"delivery_id"`
	RuleVersion    int64       `json:"rule_version"`
	Suppressed     bool        `json:"suppressed"`
	Causes         []Cause     `json:"causes,omitempty"`
	HardBlocked    bool        `json:"hard_blocked"`
	Notice         NoticeFacts `json:"notice"`
	Target         Target      `json:"target"`
	ReevaluateAt   time.Time   `json:"reevaluate_at,omitempty"`
	DecidedAt      time.Time   `json:"decided_at"`
	ReleasedAt     time.Time   `json:"released_at,omitempty"`
	ReleaseReason  string      `json:"release_reason,omitempty"`
	ReleasedCauses []string    `json:"released_causes,omitempty"`
}

// Reasons 返回所有命中原因的稳定编码列表，供需要单行说明的旧入口使用。
func (v Verdict) Reasons() []string {
	out := make([]string, 0, len(v.Causes))
	for _, c := range v.Causes {
		if c.RuleID != "" {
			out = append(out, c.Code+":"+c.RuleID)
		} else {
			out = append(out, c.Code)
		}
	}
	return out
}

type Content struct {
	Subject string            `json:"subject"`
	Body    string            `json:"body"`
	Fields  map[string]string `json:"fields,omitempty"`
}

func (c Content) Digest() string {
	h := sha256.New()
	h.Write([]byte(c.Subject))
	h.Write([]byte{0})
	h.Write([]byte(c.Body))
	keys := make([]string, 0, len(c.Fields))
	for key := range c.Fields {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		h.Write([]byte{0})
		h.Write([]byte(key))
		h.Write([]byte{0})
		h.Write([]byte(c.Fields[key]))
	}
	return hex.EncodeToString(h.Sum(nil))
}

type SourceNotice struct {
	ID             string             `json:"id"`
	AggregateKey   string             `json:"aggregate_key"`
	Revision       int64              `json:"revision"`
	Audience       string             `json:"audience"`
	Priority       int                `json:"priority"`
	Locales        map[string]Content `json:"locales"`
	Media          map[string]string  `json:"media,omitempty"`
	RequestedKinds []ChannelKind      `json:"requested_kinds,omitempty"`
	OccurredAt     time.Time          `json:"occurred_at"`
	State          NoticeState        `json:"state"`
	RetractReason  string             `json:"retract_reason,omitempty"`
}

func (n SourceNotice) Validate() error {
	if strings.TrimSpace(n.ID) == "" || strings.TrimSpace(n.AggregateKey) == "" {
		return fmt.Errorf("notice id and aggregate key are required")
	}
	if n.Revision <= 0 {
		return fmt.Errorf("revision must be positive")
	}
	if len(n.Locales) == 0 {
		return fmt.Errorf("at least one locale is required")
	}
	for locale, content := range n.Locales {
		if strings.TrimSpace(locale) == "" || (content.Subject == "" && content.Body == "") {
			return fmt.Errorf("invalid locale payload %q", locale)
		}
	}
	return nil
}

type Target struct {
	ID        string      `json:"id"`
	Kind      ChannelKind `json:"kind"`
	Address   string      `json:"address"`
	Locale    string      `json:"locale"`
	Enabled   bool        `json:"enabled"`
	MinLevel  int         `json:"min_level"`
	MediaMode string      `json:"media_mode,omitempty"`
}

type Aggregate struct {
	Key              string             `json:"key"`
	Version          int64              `json:"version"`
	NoticeIDs        []string           `json:"notice_ids"`
	LatestRevision   map[string]int64   `json:"latest_revision"`
	Locales          map[string]Content `json:"locales"`
	Media            map[string]string  `json:"media,omitempty"`
	Suppressed       bool               `json:"suppressed"`
	SuppressionCause string             `json:"suppression_cause,omitempty"`
	Retracted        bool               `json:"retracted"`
	UpdatedAt        time.Time          `json:"updated_at"`
}

type Payload struct {
	AggregateKey string            `json:"aggregate_key"`
	Version      int64             `json:"version"`
	Locale       string            `json:"locale"`
	Subject      string            `json:"subject"`
	Body         string            `json:"body"`
	Media        map[string]string `json:"media,omitempty"`
	Digest       string            `json:"digest"`
}

type Delivery struct {
	ID               string        `json:"id"`
	AggregateKey     string        `json:"aggregate_key"`
	AggregateVersion int64         `json:"aggregate_version"`
	Target           Target        `json:"target"`
	Payload          Payload       `json:"payload"`
	State            DeliveryState `json:"state"`
	Attempt          int           `json:"attempt"`
	NextAttemptAt    time.Time     `json:"next_attempt_at"`
	LeaseToken       string        `json:"lease_token,omitempty"`
	LeaseUntil       time.Time     `json:"lease_until,omitempty"`
	Supersedes       string        `json:"supersedes,omitempty"`
	CreatedAt        time.Time     `json:"created_at"`
	UpdatedAt        time.Time     `json:"updated_at"`
	LastError        string        `json:"last_error,omitempty"`
}

type Receipt struct {
	ID               string        `json:"id"`
	DeliveryID       string        `json:"delivery_id"`
	AggregateKey     string        `json:"aggregate_key"`
	AggregateVersion int64         `json:"aggregate_version"`
	TargetID         string        `json:"target_id"`
	Kind             ChannelKind   `json:"kind"`
	State            DeliveryState `json:"state"`
	RemoteID         string        `json:"remote_id,omitempty"`
	PayloadDigest    string        `json:"payload_digest"`
	Attempt          int           `json:"attempt"`
	CommittedAt      time.Time     `json:"committed_at"`
	RetractsReceipt  string        `json:"retracts_receipt,omitempty"`
}

type HistoryEvent struct {
	Sequence     int64             `json:"sequence"`
	Kind         string            `json:"kind"`
	AggregateKey string            `json:"aggregate_key,omitempty"`
	NoticeID     string            `json:"notice_id,omitempty"`
	DeliveryID   string            `json:"delivery_id,omitempty"`
	ReceiptID    string            `json:"receipt_id,omitempty"`
	At           time.Time         `json:"at"`
	Attributes   map[string]string `json:"attributes,omitempty"`
}

type Snapshot struct {
	SchemaVersion int                     `json:"schema_version"`
	Sequence      int64                   `json:"sequence"`
	Rules         RuleSet                 `json:"rules"`
	Notices       map[string]SourceNotice `json:"notices"`
	Aggregates    map[string]Aggregate    `json:"aggregates"`
	Deliveries    map[string]Delivery     `json:"deliveries"`
	Verdicts      map[string]Verdict      `json:"verdicts"`
	Receipts      map[string]Receipt      `json:"receipts"`
	Targets       map[string][]Target     `json:"targets"`
	History       []HistoryEvent          `json:"history"`
}

func NewSnapshot() Snapshot {
	return Snapshot{SchemaVersion: 2, Rules: RuleSet{Version: 1}, Notices: map[string]SourceNotice{}, Aggregates: map[string]Aggregate{}, Deliveries: map[string]Delivery{}, Verdicts: map[string]Verdict{}, Receipts: map[string]Receipt{}, Targets: map[string][]Target{}}
}
