package usage

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func TestApplyIsIdempotent(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	ctx := context.Background()
	ts := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	ev := Event{RequestID: "r1", Tenant: "acme", Model: "fast", PromptTokens: 10, CompletionTokens: 5, CostUSD: 0.25, Status: 200, Timestamp: ts}

	for i := 0; i < 3; i++ { // redelivered twice
		if _, err := Apply(ctx, rdb, ev); err != nil {
			t.Fatal(err)
		}
	}
	ev2 := ev
	ev2.RequestID, ev2.Status, ev2.CacheHit = "r2", 502, true
	Apply(ctx, rdb, ev2)

	d, err := Query(ctx, rdb, "acme", ts)
	if err != nil {
		t.Fatal(err)
	}
	if d.Requests != 2 || d.PromptTokens != 20 || d.Errors != 1 || d.CacheHits != 1 || d.CostUSD != 0.5 {
		t.Fatalf("bad rollup: %+v", d)
	}
	if d.Models["fast"]["requests"] != int64(2) {
		t.Fatalf("per-model rollup: %+v", d.Models)
	}
}

func TestEmitterToStreamToAggregator(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	log := slog.New(slog.NewTextHandler(io.Discard, nil))

	em := NewEmitter(RedisStreamSink{Client: rdb, Stream: "s", MaxLen: 1000}, 100, log)
	now := time.Now().UTC()
	for _, id := range []string{"a", "b", "c"} {
		em.Emit(Event{RequestID: id, Tenant: "acme", Model: "fast", PromptTokens: 1, Status: 200, Timestamp: now})
	}
	em.Close()

	ctx, cancel := context.WithCancel(context.Background())
	agg := &Aggregator{Client: rdb, Stream: "s", Group: "g", Consumer: "c1", Log: log}
	done := make(chan struct{})
	go func() { agg.Run(ctx); close(done) }()

	deadline := time.Now().Add(5 * time.Second)
	for {
		d, _ := Query(context.Background(), rdb, "acme", now)
		if d.Requests == 3 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("aggregated %d of 3 events", d.Requests)
		}
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	<-done
	pending, _ := rdb.XPending(context.Background(), "s", "g").Result()
	if pending.Count != 0 {
		t.Fatalf("%d messages left unacked", pending.Count)
	}
}

func TestEmitterDropsWhenFull(t *testing.T) {
	block := make(chan struct{})
	em := NewEmitter(blockingSink{block}, 1, slog.New(slog.NewTextHandler(io.Discard, nil)))
	for i := 0; i < 1000; i++ {
		em.Emit(Event{})
	}
	if em.Dropped() == 0 {
		t.Fatal("full queue should drop, not block")
	}
	close(block)
	em.Close()
}

type blockingSink struct{ c chan struct{} }

func (b blockingSink) Write(context.Context, []Event) error { <-b.c; return nil }
