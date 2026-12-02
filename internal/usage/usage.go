// Package usage emits one event per gateway request and aggregates them.
//
// The gateway never writes analytics synchronously: events go into a bounded
// in-memory queue and a background goroutine ships them to a sink (Redis
// Streams in production). If the sink is slow or down, events are dropped and
// counted rather than adding latency to user requests.
package usage

import (
	"context"
	"encoding/json"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
)

type Event struct {
	RequestID        string    `json:"request_id"`
	Tenant           string    `json:"tenant"`
	Model            string    `json:"model"` // alias the client asked for
	Provider         string    `json:"provider,omitempty"`
	UpstreamModel    string    `json:"upstream_model,omitempty"`
	PromptTokens     int       `json:"prompt_tokens"`
	CompletionTokens int       `json:"completion_tokens"`
	CostUSD          float64   `json:"cost_usd"`
	LatencyMs        int64     `json:"latency_ms"`
	TTFTMs           int64     `json:"ttft_ms,omitempty"`
	Attempts         int       `json:"attempts"`
	Stream           bool      `json:"stream"`
	CacheHit         bool      `json:"cache_hit"`
	Status           int       `json:"status"`
	Error            string    `json:"error,omitempty"`
	Timestamp        time.Time `json:"ts"`
}

type Sink interface {
	Write(ctx context.Context, batch []Event) error
}

// Emitter batches events asynchronously.
type Emitter struct {
	ch      chan Event
	sink    Sink
	dropped atomic.Int64
	wg      sync.WaitGroup
	log     *slog.Logger
}

func NewEmitter(sink Sink, buffer int, log *slog.Logger) *Emitter {
	e := &Emitter{ch: make(chan Event, buffer), sink: sink, log: log}
	e.wg.Add(1)
	go e.loop()
	return e
}

// Emit never blocks.
func (e *Emitter) Emit(ev Event) {
	select {
	case e.ch <- ev:
	default:
		e.dropped.Add(1)
	}
}

func (e *Emitter) Dropped() int64 { return e.dropped.Load() }

func (e *Emitter) loop() {
	defer e.wg.Done()
	const maxBatch = 256
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	batch := make([]Event, 0, maxBatch)
	flush := func() {
		if len(batch) == 0 {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if err := e.sink.Write(ctx, batch); err != nil {
			e.dropped.Add(int64(len(batch)))
			e.log.Warn("usage sink write failed", "err", err, "events", len(batch))
		}
		cancel()
		batch = batch[:0]
	}
	for {
		select {
		case ev, ok := <-e.ch:
			if !ok {
				flush()
				return
			}
			batch = append(batch, ev)
			if len(batch) >= maxBatch {
				flush()
			}
		case <-ticker.C:
			flush()
		}
	}
}

// Close drains the queue; call after the HTTP server has stopped.
func (e *Emitter) Close() {
	close(e.ch)
	e.wg.Wait()
}

// --- sinks ---

type LogSink struct{ Log *slog.Logger }

func (s LogSink) Write(_ context.Context, batch []Event) error {
	for _, ev := range batch {
		s.Log.Info("usage", "event", ev)
	}
	return nil
}

type NopSink struct{}

func (NopSink) Write(context.Context, []Event) error { return nil }

// MemorySink keeps events in memory (tests).
type MemorySink struct {
	mu     sync.Mutex
	Events []Event
}

func (s *MemorySink) Write(_ context.Context, batch []Event) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.Events = append(s.Events, batch...)
	return nil
}

func (s *MemorySink) Snapshot() []Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Event(nil), s.Events...)
}

// RedisStreamSink appends events to a capped Redis Stream, consumed by the
// usage-worker service via a consumer group.
type RedisStreamSink struct {
	Client redis.Cmdable
	Stream string
	MaxLen int64
}

func (s RedisStreamSink) Write(ctx context.Context, batch []Event) error {
	pipe := s.Client.Pipeline()
	for _, ev := range batch {
		b, err := json.Marshal(ev)
		if err != nil {
			return err
		}
		pipe.XAdd(ctx, &redis.XAddArgs{
			Stream: s.Stream,
			MaxLen: s.MaxLen,
			Approx: true,
			Values: map[string]any{"event": b},
		})
	}
	_, err := pipe.Exec(ctx)
	return err
}
