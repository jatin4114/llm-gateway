package cache

import (
	"context"
	"testing"
	"time"

	"github.com/jatin4114/llm-gateway/internal/types"
)

func TestKeyScopedPerTenant(t *testing.T) {
	r := &types.ChatRequest{Model: "m", Messages: []types.ChatMessage{{Role: "user", Content: "x"}}}
	if Key("a", r) == Key("b", r) {
		t.Fatal("tenants share cache keys")
	}
	r2 := *r
	r2.Messages = []types.ChatMessage{{Role: "user", Content: "y"}}
	if Key("a", r) == Key("a", &r2) {
		t.Fatal("different prompts share a key")
	}
}

func TestMemoryLRUAndTTL(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(0, 0)
	m := NewMemory(2)
	m.now = func() time.Time { return now }
	m.Set(ctx, "a", []byte("1"), time.Minute)
	m.Set(ctx, "b", []byte("2"), time.Minute)
	m.Get(ctx, "a") // a is now most recent
	m.Set(ctx, "c", []byte("3"), time.Minute)
	if _, ok, _ := m.Get(ctx, "b"); ok {
		t.Fatal("LRU entry b not evicted")
	}
	if v, ok, _ := m.Get(ctx, "a"); !ok || string(v) != "1" {
		t.Fatal("recently used entry evicted")
	}
	now = now.Add(2 * time.Minute)
	if _, ok, _ := m.Get(ctx, "a"); ok {
		t.Fatal("expired entry returned")
	}
}
