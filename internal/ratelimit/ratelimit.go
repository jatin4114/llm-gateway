// Package ratelimit implements per-tenant token buckets for requests/minute
// and tokens/minute, in memory (single replica) or in Redis (shared by all replicas).
package ratelimit

import (
	"context"
	"math"
	"sync"
	"time"
)

type Decision struct {
	Allowed    bool
	Remaining  int
	RetryAfter time.Duration
}

// Limiter is a token bucket refilled continuously at perMinute/60 per second
// with capacity perMinute.
//
// Token-per-minute limits can't be checked exactly up front because completion
// length is unknown until the response finishes. The gateway therefore Takes an
// estimate before the call and Adjusts by (actual - estimate) after, letting
// the bucket go into debt; the debt throttles that tenant's next requests.
type Limiter interface {
	Take(ctx context.Context, key string, perMinute, cost int) (Decision, error)
	Adjust(ctx context.Context, key string, perMinute, delta int) error
}

type bucket struct {
	tokens float64
	last   time.Time
}

// Memory is an in-process Limiter. Buckets idle for >2 minutes are swept.
type Memory struct {
	mu      sync.Mutex
	buckets map[string]*bucket
	now     func() time.Time
	sweptAt time.Time
}

func NewMemory() *Memory {
	return &Memory{buckets: map[string]*bucket{}, now: time.Now}
}

func (m *Memory) refill(key string, capacity float64) *bucket {
	now := m.now()
	if now.Sub(m.sweptAt) > time.Minute {
		for k, b := range m.buckets {
			if now.Sub(b.last) > 2*time.Minute {
				delete(m.buckets, k)
			}
		}
		m.sweptAt = now
	}
	b, ok := m.buckets[key]
	if !ok {
		b = &bucket{tokens: capacity, last: now}
		m.buckets[key] = b
		return b
	}
	rate := capacity / 60.0 // per second
	b.tokens = math.Min(capacity, b.tokens+now.Sub(b.last).Seconds()*rate)
	b.last = now
	return b
}

func (m *Memory) Take(_ context.Context, key string, perMinute, cost int) (Decision, error) {
	if perMinute <= 0 {
		return Decision{Allowed: true, Remaining: -1}, nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	capacity := float64(perMinute)
	b := m.refill(key, capacity)
	need := math.Min(float64(cost), capacity) // oversized requests wait for a full bucket
	if b.tokens >= need {
		b.tokens -= float64(cost)
		return Decision{Allowed: true, Remaining: int(math.Max(0, b.tokens))}, nil
	}
	wait := (need - b.tokens) / (capacity / 60.0)
	return Decision{Allowed: false, RetryAfter: time.Duration(math.Ceil(wait*1000)) * time.Millisecond}, nil
}

func (m *Memory) Adjust(_ context.Context, key string, perMinute, delta int) error {
	if perMinute <= 0 || delta == 0 {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	capacity := float64(perMinute)
	b := m.refill(key, capacity)
	b.tokens = math.Min(capacity, b.tokens-float64(delta))
	return nil
}
