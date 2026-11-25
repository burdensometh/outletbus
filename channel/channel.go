package channel

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"outletbus/model"
)

type Result struct {
	RemoteID   string
	AcceptedAt time.Time
}
type Driver interface {
	Deliver(context.Context, model.Target, model.Payload, string) (Result, error)
	Retract(context.Context, model.Target, model.Receipt, string, string) (Result, error)
}

type Registry struct{ drivers map[model.ChannelKind]Driver }

func NewRegistry() *Registry                                       { return &Registry{drivers: map[model.ChannelKind]Driver{}} }
func (r *Registry) Register(kind model.ChannelKind, driver Driver) { r.drivers[kind] = driver }
func (r *Registry) Driver(kind model.ChannelKind) (Driver, error) {
	d, ok := r.drivers[kind]
	if !ok {
		return nil, fmt.Errorf("no channel driver for %s", kind)
	}
	return d, nil
}

type FileSink struct {
	mu       sync.Mutex
	Root     string
	Failures map[string]int
	now      func() time.Time
}

func NewFileSink(root string) *FileSink {
	return &FileSink{Root: root, Failures: map[string]int{}, now: func() time.Time { return time.Now().UTC() }}
}
func (s *FileSink) Fail(targetID string, count int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.Failures[targetID] = count
}
func (s *FileSink) Deliver(_ context.Context, target model.Target, payload model.Payload, idempotency string) (Result, error) {
	return s.write(target, "deliver", payload, model.Receipt{}, "", idempotency)
}
func (s *FileSink) Retract(_ context.Context, target model.Target, receipt model.Receipt, reason, idempotency string) (Result, error) {
	return s.write(target, "retract", model.Payload{}, receipt, reason, idempotency)
}
func (s *FileSink) write(target model.Target, action string, payload model.Payload, receipt model.Receipt, reason, idem string) (Result, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if n := s.Failures[target.ID]; n > 0 {
		s.Failures[target.ID] = n - 1
		return Result{}, fmt.Errorf("controlled %s failure for %s", action, target.ID)
	}
	if err := os.MkdirAll(s.Root, 0o755); err != nil {
		return Result{}, err
	}
	path := filepath.Join(s.Root, target.ID+".jsonl")
	existing, _ := os.ReadFile(path)
	marker := `"idempotency":"` + idem + `"`
	if strings.Contains(string(existing), marker) {
		return Result{RemoteID: idem, AcceptedAt: s.now()}, nil
	}
	record := map[string]any{"action": action, "target": target, "payload": payload, "receipt": receipt, "reason": reason, "idempotency": idem, "at": s.now()}
	data, _ := json.Marshal(record)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return Result{}, err
	}
	defer f.Close()
	if _, err = f.Write(append(data, '\n')); err != nil {
		return Result{}, err
	}
	if err = f.Sync(); err != nil {
		return Result{}, err
	}
	return Result{RemoteID: idem, AcceptedAt: s.now()}, nil
}

type Webhook struct{ Client *http.Client }

func (w Webhook) Deliver(ctx context.Context, target model.Target, payload model.Payload, idem string) (Result, error) {
	return w.post(ctx, target, map[string]any{"action": "deliver", "payload": payload}, idem)
}
func (w Webhook) Retract(ctx context.Context, target model.Target, receipt model.Receipt, reason, idem string) (Result, error) {
	return w.post(ctx, target, map[string]any{"action": "retract", "receipt": receipt, "reason": reason}, idem)
}
func (w Webhook) post(ctx context.Context, target model.Target, body any, idem string) (Result, error) {
	u, err := url.Parse(target.Address)
	if err != nil {
		return Result{}, err
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return Result{}, fmt.Errorf("unsupported webhook scheme")
	}
	data, _ := json.Marshal(body)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target.Address, strings.NewReader(string(data)))
	if err != nil {
		return Result{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", idem)
	client := w.Client
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Second}
	}
	resp, err := client.Do(req)
	if err != nil {
		return Result{}, err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return Result{}, fmt.Errorf("webhook status %d", resp.StatusCode)
	}
	remote := resp.Header.Get("X-Receipt-ID")
	if remote == "" {
		remote = idem
	}
	return Result{RemoteID: remote, AcceptedAt: time.Now().UTC()}, nil
}
