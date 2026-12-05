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

const (
	SchemaVersionV1 = 1
	SchemaVersionV2 = 2
	SchemaVersionV3 = 3
)

// ReceiptIndex is the v3 target index. It maps aggregate key -> target id ->
// the receipt IDs committed for that (aggregate, target) pair. Every receipt
// side (delivered and retracted) is indexed; receipt details stay in
// Snapshot.Receipts, which is the authoritative, rebuildable basis. Index
// entry lists are kept sorted and de-duplicated so replaying a batch never
// grows an entry.
type ReceiptIndex struct {
	Aggregates map[string]map[string]*TargetReceiptIndex `json:"aggregates"`
}

// TargetReceiptIndex is the per-(aggregate, target) bucket of receipt IDs.
type TargetReceiptIndex struct {
	TargetID string   `json:"target_id"`
	Receipts []string `json:"receipts"`
}

func NewReceiptIndex() *ReceiptIndex {
	return &ReceiptIndex{Aggregates: map[string]map[string]*TargetReceiptIndex{}}
}

// Add merges one receipt into the index. It reports whether the receipt ID
// was newly inserted; repeated calls with the same receipt are idempotent.
func (i *ReceiptIndex) Add(r Receipt) bool {
	if i == nil {
		return false
	}
	byTarget, ok := i.Aggregates[r.AggregateKey]
	if !ok || byTarget == nil {
		byTarget = map[string]*TargetReceiptIndex{}
		i.Aggregates[r.AggregateKey] = byTarget
	}
	bucket, ok := byTarget[r.TargetID]
	if !ok || bucket == nil {
		bucket = &TargetReceiptIndex{TargetID: r.TargetID}
		byTarget[r.TargetID] = bucket
	}
	for _, id := range bucket.Receipts {
		if id == r.ID {
			return false
		}
	}
	bucket.Receipts = append(bucket.Receipts, r.ID)
	sort.Strings(bucket.Receipts)
	return true
}

// Has reports whether the receipt ID is present in the named bucket.
func (i *ReceiptIndex) Has(aggregateKey, targetID, receiptID string) bool {
	if i == nil {
		return false
	}
	bucket, ok := i.Aggregates[aggregateKey][targetID]
	if !ok || bucket == nil {
		return false
	}
	for _, id := range bucket.Receipts {
		if id == receiptID {
			return true
		}
	}
	return false
}

// Len returns the total number of indexed receipt IDs across all buckets.
func (i *ReceiptIndex) Len() int {
	if i == nil {
		return 0
	}
	n := 0
	for _, byTarget := range i.Aggregates {
		for _, bucket := range byTarget {
			if bucket != nil {
				n += len(bucket.Receipts)
			}
		}
	}
	return n
}

// ReceiptIDs returns the sorted receipt IDs for one aggregate and optional
// target. An empty targetID gathers every target bucket of the aggregate.
func (i *ReceiptIndex) ReceiptIDs(aggregateKey, targetID string) []string {
	if i == nil {
		return nil
	}
	byTarget, ok := i.Aggregates[aggregateKey]
	if !ok {
		return []string{}
	}
	out := []string{}
	if targetID != "" {
		if bucket, ok := byTarget[targetID]; ok && bucket != nil {
			out = append(out, bucket.Receipts...)
		}
		sort.Strings(out)
		return out
	}
	for _, bucket := range byTarget {
		if bucket != nil {
			out = append(out, bucket.Receipts...)
		}
	}
	sort.Strings(out)
	return out
}

// IndexBackfill is the persistent watermark of the online v2 -> v3 target
// index backfill. The watermark is committed inside the same atomic snapshot
// as the index batch it describes, so an interruption resumes at the last
// durable position. Re-processing a range is safe because index insertion is
// keyed by receipt ID. Completed is the completion marker: before it is set
// the legacy receipt basis (Snapshot.Receipts and the preserved pre-v3 file)
// must remain available and queries keep using the authoritative scan.
type IndexBackfill struct {
	StartedAt   time.Time `json:"started_at,omitempty"`
	UpdatedAt   time.Time `json:"updated_at,omitempty"`
	CompletedAt time.Time `json:"completed_at,omitempty"`
	// SourceSchema is the on-disk schema the backfill started from (1 or 2).
	SourceSchema int `json:"source_schema,omitempty"`
	// Cursor is the last receipt ID processed in sorted receipt-ID order.
	Cursor string `json:"cursor"`
	// Batches counts committed watermark batches.
	Batches int `json:"batches"`
	// LastBatch is the number of receipt IDs in the most recent batch.
	LastBatch int `json:"last_batch,omitempty"`
	// Completed is the durable completion marker.
	Completed bool `json:"completed"`
}

type Snapshot struct {
	SchemaVersion int                     `json:"schema_version"`
	Sequence      int64                   `json:"sequence"`
	Notices       map[string]SourceNotice `json:"notices"`
	Aggregates    map[string]Aggregate    `json:"aggregates"`
	Deliveries    map[string]Delivery     `json:"deliveries"`
	Receipts      map[string]Receipt      `json:"receipts"`
	Targets       map[string][]Target     `json:"targets"`
	History       []HistoryEvent          `json:"history"`
	// ReceiptIndex is the v3 aggregate/target index. Absent in snapshots
	// decoded from v2 files until backfill or an index-maintaining write
	// initializes it; query paths fall back to a full scan while it is
	// missing or the backfill watermark is unfinished.
	ReceiptIndex *ReceiptIndex `json:"receipt_index,omitempty"`
	// IndexBackfill is the persistent online-backfill watermark.
	IndexBackfill *IndexBackfill `json:"index_backfill,omitempty"`
}

func NewSnapshot() Snapshot {
	return Snapshot{SchemaVersion: SchemaVersionV3, Notices: map[string]SourceNotice{}, Aggregates: map[string]Aggregate{}, Deliveries: map[string]Delivery{}, Receipts: map[string]Receipt{}, Targets: map[string][]Target{}, History: []HistoryEvent{}}
}
