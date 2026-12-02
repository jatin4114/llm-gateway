package ratelimit

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

// Both implementations must behave identically; run the same suite on each.
func limiters(t *testing.T) map[string]Limiter {
	mr := miniredis.RunT(t)
	return map[string]Limiter{
		"memory": NewMemory(),
		"redis":  NewRedis(redis.NewClient(&redis.Options{Addr: mr.Addr()})),
	}
}

func TestBucketExhausts(t *testing.T) {
	ctx := context.Background()
	for name, l := range limiters(t) {
		t.Run(name, func(t *testing.T) {
			for i := 0; i < 5; i++ {
				d, err := l.Take(ctx, "k", 5, 1)
				if err != nil || !d.Allowed {
					t.Fatalf("request %d denied: %v", i, err)
				}
			}
			d, _ := l.Take(ctx, "k", 5, 1)
			if d.Allowed {
				t.Fatal("6th request allowed with limit 5")
			}
			if d.RetryAfter <= 0 || d.RetryAfter > 13*time.Second {
				t.Fatalf("retry after %s, want ~12s", d.RetryAfter)
			}
		})
	}
}

func TestDebtThrottles(t *testing.T) {
	ctx := context.Background()
	for name, l := range limiters(t) {
		t.Run(name, func(t *testing.T) {
			if d, _ := l.Take(ctx, "tpm", 1000, 100); !d.Allowed {
				t.Fatal("first take denied")
			}
			// Actual usage was 1500 more than estimated: bucket goes negative.
			if err := l.Adjust(ctx, "tpm", 1000, 1500); err != nil {
				t.Fatal(err)
			}
			if d, _ := l.Take(ctx, "tpm", 1000, 1); d.Allowed {
				t.Fatal("tenant in debt was allowed")
			}
		})
	}
}

func TestKeysIsolatedAndUnlimited(t *testing.T) {
	ctx := context.Background()
	for name, l := range limiters(t) {
		t.Run(name, func(t *testing.T) {
			l.Take(ctx, "a", 1, 1)
			if d, _ := l.Take(ctx, "b", 1, 1); !d.Allowed {
				t.Fatal("keys share a bucket")
			}
			if d, _ := l.Take(ctx, "c", 0, 1_000_000); !d.Allowed {
				t.Fatal("limit 0 should mean unlimited")
			}
		})
	}
}

func TestMemoryRefill(t *testing.T) {
	now := time.Unix(1000, 0)
	m := NewMemory()
	m.now = func() time.Time { return now }
	ctx := context.Background()
	for i := 0; i < 60; i++ {
		m.Take(ctx, "k", 60, 1)
	}
	if d, _ := m.Take(ctx, "k", 60, 1); d.Allowed {
		t.Fatal("should be empty")
	}
	now = now.Add(2 * time.Second) // 60/min = 1/s
	if d, _ := m.Take(ctx, "k", 60, 2); !d.Allowed {
		t.Fatal("should have refilled 2 tokens")
	}
}
