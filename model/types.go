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

// SourceRef identifies the source revision that currently owns a rendered
// slot (locale or media kind) inside an aggregate. Revisions are per notice
// id, so the notice id breaks ties deterministically across notices.
type SourceRef struct {
	NoticeID string `json:"notice_id"`
	Revision int64  `json:"revision"`
}

// NewerThan reports whether r should replace other as the owner of a slot.
// Equal ordering is kept by the incumbent so merges are idempotent.
func (r SourceRef) NewerThan(other SourceRef) bool {
	if other.NoticeID == "" && other.Revision == 0 {
		return true
	}
	if r.Revision != other.Revision {
		return r.Revision > other.Revision
	}
	return r.NoticeID > other.NoticeID
}

type Aggregate struct {
	Key              string               `json:"key"`
	Version          int64                `json:"version"`
	NoticeIDs        []string             `json:"notice_ids"`
	LatestRevision   map[string]int64     `json:"latest_revision"`
	Locales          map[string]Content   `json:"locales"`
	LocaleSource     map[string]SourceRef `json:"locale_source,omitempty"`
	Media            map[string]string    `json:"media,omitempty"`
	MediaSource      map[string]SourceRef `json:"media_source,omitempty"`
	Suppressed       bool                 `json:"suppressed"`
	SuppressionCause string               `json:"suppression_cause,omitempty"`
	Retracted        bool                 `json:"retracted"`
	UpdatedAt        time.Time            `json:"updated_at"`
}

// Window is the durable aggregation window for one aggregate key. While it
// is open, revisions only advance Version; no delivery is created until the
// window is flushed at or after Deadline. The routing fields capture the
// latest revision so the flush can resolve targets deterministically.
type Window struct {
	AggregateKey   string        `json:"aggregate_key"`
	OpenedAt       time.Time     `json:"opened_at"`
	Deadline       time.Time     `json:"deadline"`
	Version        int64         `json:"version"`
	Audience       string        `json:"audience"`
	Priority       int           `json:"priority"`
	RequestedKinds []ChannelKind `json:"requested_kinds,omitempty"`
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
	Notices       map[string]SourceNotice `json:"notices"`
	Aggregates    map[string]Aggregate    `json:"aggregates"`
	Windows       map[string]Window       `json:"windows,omitempty"`
	Deliveries    map[string]Delivery     `json:"deliveries"`
	Receipts      map[string]Receipt      `json:"receipts"`
	Targets       map[string][]Target     `json:"targets"`
	History       []HistoryEvent          `json:"history"`
}

func NewSnapshot() Snapshot {
	return Snapshot{SchemaVersion: 2, Notices: map[string]SourceNotice{}, Aggregates: map[string]Aggregate{}, Windows: map[string]Window{}, Deliveries: map[string]Delivery{}, Receipts: map[string]Receipt{}, Targets: map[string][]Target{}}
}
