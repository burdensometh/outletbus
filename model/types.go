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

// TargetVersion is an immutable snapshot of one audience's whole target set.
// Every publish binds to exactly one of these versions, so enabled flags,
// addresses and locales used together always come from the same replacement.
type TargetVersion struct {
	Audience  string    `json:"audience"`
	Version   int64     `json:"version"`
	Targets   []Target  `json:"targets"`
	UpdatedAt time.Time `json:"updated_at"`
}

// TargetDecision records the routing verdict a publish made for one target.
type TargetDecision struct {
	TargetID   string      `json:"target_id"`
	Kind       ChannelKind `json:"kind"`
	Suppressed bool        `json:"suppressed"`
	Reason     string      `json:"reason,omitempty"`
}

// PublishRecord is the durable, readable binding between a notice revision and
// the target configuration version that its deliveries were resolved against.
// It is also the idempotency record for repeated publishes of the same revision.
type PublishRecord struct {
	NoticeID            string           `json:"notice_id"`
	Revision            int64            `json:"revision"`
	AggregateKey        string           `json:"aggregate_key"`
	AggregateVersion    int64            `json:"aggregate_version"`
	Aggregate           Aggregate        `json:"aggregate"`
	Audience            string           `json:"audience"`
	TargetConfigVersion int64            `json:"target_config_version"`
	Decisions           []TargetDecision `json:"decisions"`
}

// PublishResult is what a publish returns. The aggregate is embedded so
// callers keep reading key/version directly, while the bound target config
// version and the resolved target decisions stay visible and replayable.
type PublishResult struct {
	Aggregate
	TargetConfigVersion int64            `json:"target_config_version"`
	Decisions           []TargetDecision `json:"decisions"`
}

type Aggregate struct {
	Key                 string             `json:"key"`
	Version             int64              `json:"version"`
	TargetConfigVersion int64              `json:"target_config_version,omitempty"`
	NoticeIDs           []string           `json:"notice_ids"`
	LatestRevision      map[string]int64   `json:"latest_revision"`
	Locales             map[string]Content `json:"locales"`
	Media               map[string]string  `json:"media,omitempty"`
	Suppressed          bool               `json:"suppressed"`
	SuppressionCause    string             `json:"suppression_cause,omitempty"`
	Retracted           bool               `json:"retracted"`
	UpdatedAt           time.Time          `json:"updated_at"`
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
	ID                  string        `json:"id"`
	AggregateKey        string        `json:"aggregate_key"`
	AggregateVersion    int64         `json:"aggregate_version"`
	TargetConfigVersion int64         `json:"target_config_version"`
	Target              Target        `json:"target"`
	Payload             Payload       `json:"payload"`
	State               DeliveryState `json:"state"`
	Attempt             int           `json:"attempt"`
	NextAttemptAt       time.Time     `json:"next_attempt_at"`
	LeaseToken          string        `json:"lease_token,omitempty"`
	LeaseUntil          time.Time     `json:"lease_until,omitempty"`
	Supersedes          string        `json:"supersedes,omitempty"`
	CreatedAt           time.Time     `json:"created_at"`
	UpdatedAt           time.Time     `json:"updated_at"`
	LastError           string        `json:"last_error,omitempty"`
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
	Deliveries    map[string]Delivery     `json:"deliveries"`
	Receipts      map[string]Receipt      `json:"receipts"`
	Targets       map[string][]Target     `json:"targets"`
	// TargetVersions keeps the current (and therefore bound) edition of each
	// audience's target set; Targets itself mirrors the current version.
	TargetVersions map[string]TargetVersion `json:"target_versions,omitempty"`
	Publishes      map[string]PublishRecord `json:"publishes,omitempty"`
	History        []HistoryEvent           `json:"history"`
}

func NewSnapshot() Snapshot {
	return Snapshot{SchemaVersion: 2, Notices: map[string]SourceNotice{}, Aggregates: map[string]Aggregate{}, Deliveries: map[string]Delivery{}, Receipts: map[string]Receipt{}, Targets: map[string][]Target{}, TargetVersions: map[string]TargetVersion{}, Publishes: map[string]PublishRecord{}}
}
