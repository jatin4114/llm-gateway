// Package cache stores completed responses keyed by a hash of the request.
// Identical deterministic prompts (temperature 0: classifiers, extractors,
// evals) are common in production and cost real money every time.
package cache

import (
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/jatin4114/llm-gateway/internal/types"
)

type Cache interface {
	Get(ctx context.Context, key string) ([]byte, bool, error)
	Set(ctx context.Context, key string, val []byte, ttl time.Duration) error
}

// Key is scoped per tenant so one customer can never read another's responses.
func Key(tenant string, req *types.ChatRequest) string {
	h := sha256.New()
	enc := json.NewEncoder(h)
	_ = enc.Encode(struct {
		Tenant      string              `json:"t"`
		Model       string              `json:"m"`
		Messages    []types.ChatMessage `json:"msgs"`
		Temperature *float64            `json:"temp"`
		TopP        *float64            `json:"top_p"`
		MaxTokens   *int                `json:"max"`
		Stop        []string            `json:"stop"`
	}{tenant, req.Model, req.Messages, req.Temperature, req.TopP, req.MaxTokens, req.Stop})
	return "cache:" + hex.EncodeToString(h.Sum(nil))
}

// --- in-memory LRU with TTL ---

type entry struct {
	key     string
	val     []byte
	expires time.Time
}

type Memory struct {
	mu    sync.Mutex
	max   int
	ll    *list.List
	items map[string]*list.Element
	now   func() time.Time
}

func NewMemory(maxEntries int) *Memory {
	return &Memory{max: maxEntries, ll: list.New(), items: map[string]*list.Element{}, now: time.Now}
}

func (m *Memory) Get(_ context.Context, key string) ([]byte, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	el, ok := m.items[key]
	if !ok {
		return nil, false, nil
	}
	e := el.Value.(*entry)
	if m.now().After(e.expires) {
		m.ll.Remove(el)
		delete(m.items, key)
		return nil, false, nil
	}
	m.ll.MoveToFront(el)
	return e.val, true, nil
}

func (m *Memory) Set(_ context.Context, key string, val []byte, ttl time.Duration) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if el, ok := m.items[key]; ok {
		e := el.Value.(*entry)
		e.val, e.expires = val, m.now().Add(ttl)
		m.ll.MoveToFront(el)
		return nil
	}
	m.items[key] = m.ll.PushFront(&entry{key: key, val: val, expires: m.now().Add(ttl)})
	for m.ll.Len() > m.max {
		oldest := m.ll.Back()
		m.ll.Remove(oldest)
		delete(m.items, oldest.Value.(*entry).key)
	}
	return nil
}

func (m *Memory) Len() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.ll.Len()
}

// --- Redis ---

type Redis struct{ client redis.Cmdable }

func NewRedis(client redis.Cmdable) *Redis { return &Redis{client: client} }

func (r *Redis) Get(ctx context.Context, key string) ([]byte, bool, error) {
	b, err := r.client.Get(ctx, key).Bytes()
	if err == redis.Nil {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	return b, true, nil
}

func (r *Redis) Set(ctx context.Context, key string, val []byte, ttl time.Duration) error {
	return r.client.Set(ctx, key, val, ttl).Err()
}
