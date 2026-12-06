package reliability

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/BrianObonyo/streamforge/internal/streaming"
)

// Dead-letter reasons. Kept as constants so dashboards can group by them.
const (
	ReasonPoison   = "poison_undecodable" // bytes were not valid JSON
	ReasonInvalid  = "invalid_event"      // decoded but failed validation
	ReasonTooLate  = "too_late"           // beyond allowed lateness
	ReasonSinkFail = "sink_failure"       // retries exhausted
)

// DeadLetter is what lands in the DLQ: the original bytes untouched, plus enough
// context to understand and replay the failure later.
type DeadLetter struct {
	Reason    string    `json:"reason"`
	Error     string    `json:"error,omitempty"`
	Topic     string    `json:"topic"`
	Partition int       `json:"partition"`
	Offset    int64     `json:"offset"`
	Key       []byte    `json:"key,omitempty"`   // base64 in JSON
	Value     []byte    `json:"value,omitempty"` // original payload, byte-for-byte
	FailedAt  time.Time `json:"failed_at"`
}

// DLQ receives messages the pipeline cannot or should not process. Parking them
// (rather than crashing, or silently dropping) keeps one poison message from
// blocking a partition while still making every loss auditable.
type DLQ interface {
	Send(ctx context.Context, d DeadLetter) error
}

// DeadLetterQuery filters and bounds operator-visible dead-letter records.
type DeadLetterQuery struct {
	Reason string
	Topic  string
	Limit  int
}

// DeadLetterStore persists dead letters for later inspection and replay.
type DeadLetterStore interface {
	WriteDeadLetter(ctx context.Context, d DeadLetter) error
	ListDeadLetters(ctx context.Context, q DeadLetterQuery) ([]DeadLetter, error)
	CountDeadLetters(ctx context.Context, q DeadLetterQuery) (map[string]int, error)
}

// BrokerDLQ publishes dead letters as JSON to a broker topic.
type BrokerDLQ struct {
	P     streaming.Producer
	Topic string
}

// Send implements DLQ. The partition key is the source partition so dead letters
// from one partition stay ordered relative to each other.
func (b *BrokerDLQ) Send(ctx context.Context, d DeadLetter) error {
	if b == nil || b.P == nil {
		return fmt.Errorf("broker DLQ: producer is not configured")
	}
	if err := ValidateDeadLetter(d); err != nil {
		return err
	}
	payload, err := json.Marshal(d)
	if err != nil {
		return err
	}
	_, _, err = b.P.Produce(ctx, b.Topic, []byte(d.Topic+"/"+itoa(d.Partition)), payload)
	return err
}

// MemDLQ collects dead letters in memory (tests and the demo).
type MemDLQ struct {
	mu    sync.Mutex
	items []DeadLetter
}

func (m *MemDLQ) Send(ctx context.Context, d DeadLetter) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := ValidateDeadLetter(d); err != nil {
		return err
	}
	m.mu.Lock()
	d.Key = append([]byte(nil), d.Key...)
	d.Value = append([]byte(nil), d.Value...)
	m.items = append(m.items, d)
	m.mu.Unlock()
	return nil
}

// ValidateDeadLetter rejects records that would make an operator or replay path
// unsafe to interpret.
func ValidateDeadLetter(d DeadLetter) error {
	if d.Reason == "" {
		return fmt.Errorf("dead letter: reason is required")
	}
	if d.Topic == "" {
		return fmt.Errorf("dead letter: topic is required")
	}
	if d.Partition < 0 {
		return fmt.Errorf("dead letter: partition must be >= 0")
	}
	if d.Offset < -1 {
		return fmt.Errorf("dead letter: offset must be >= -1")
	}
	if d.FailedAt.IsZero() {
		return fmt.Errorf("dead letter: failed_at is required")
	}
	return nil
}

// WriteDeadLetter implements DeadLetterStore.
func (m *MemDLQ) WriteDeadLetter(ctx context.Context, d DeadLetter) error {
	return m.Send(ctx, d)
}

// ListDeadLetters implements DeadLetterStore, newest first.
func (m *MemDLQ) ListDeadLetters(ctx context.Context, q DeadLetterQuery) ([]DeadLetter, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if q.Limit <= 0 {
		q.Limit = 100
	}
	if q.Limit > 1000 {
		q.Limit = 1000
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]DeadLetter, 0, min(q.Limit, len(m.items)))
	for i := len(m.items) - 1; i >= 0 && len(out) < q.Limit; i-- {
		d := m.items[i]
		if q.Reason != "" && d.Reason != q.Reason {
			continue
		}
		if q.Topic != "" && d.Topic != q.Topic {
			continue
		}
		d.Key = append([]byte(nil), d.Key...)
		d.Value = append([]byte(nil), d.Value...)
		out = append(out, d)
	}
	return out, nil
}

// CountDeadLetters implements DeadLetterStore.
func (m *MemDLQ) CountDeadLetters(ctx context.Context, q DeadLetterQuery) (map[string]int, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	out := map[string]int{}
	for _, d := range m.items {
		if q.Reason != "" && d.Reason != q.Reason {
			continue
		}
		if q.Topic != "" && d.Topic != q.Topic {
			continue
		}
		out[d.Reason]++
	}
	return out, nil
}

// Items returns a snapshot.
func (m *MemDLQ) Items() []DeadLetter {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]DeadLetter(nil), m.items...)
}

// CountByReason tallies the DLQ contents.
func (m *MemDLQ) CountByReason() map[string]int {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := map[string]int{}
	for _, d := range m.items {
		out[d.Reason]++
	}
	return out
}

// NopDLQ discards everything; used when no DLQ is configured.
type NopDLQ struct{}

func (NopDLQ) Send(context.Context, DeadLetter) error { return nil }

func itoa(n int) string {
	b, _ := json.Marshal(n)
	return string(b)
}
