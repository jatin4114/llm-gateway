// Package budget tracks month-to-date USD spend per tenant so a hard monthly
// cap can be enforced before a request reaches a paid upstream.
//
// Enforcement is check-then-spend, so concurrent in-flight requests can
// overshoot the cap by at most their combined cost. That is the usual trade-off:
// an exact cap would need a reservation round-trip on every request.
package budget

import (
	"context"
	"strconv"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

type Tracker interface {
	Spent(ctx context.Context, tenant string) (float64, error)
	Add(ctx context.Context, tenant string, usd float64) error
}

func month(t time.Time) string { return t.UTC().Format("2006-01") }

type Memory struct {
	mu    sync.Mutex
	spent map[string]float64
	now   func() time.Time
}

func NewMemory() *Memory { return &Memory{spent: map[string]float64{}, now: time.Now} }

func (m *Memory) Spent(_ context.Context, tenant string) (float64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.spent[tenant+":"+month(m.now())], nil
}

func (m *Memory) Add(_ context.Context, tenant string, usd float64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.spent[tenant+":"+month(m.now())] += usd
	return nil
}

type Redis struct {
	client redis.Cmdable
	now    func() time.Time
}

func NewRedis(client redis.Cmdable) *Redis { return &Redis{client: client, now: time.Now} }

func (r *Redis) key(tenant string) string { return "spend:" + tenant + ":" + month(r.now()) }

func (r *Redis) Spent(ctx context.Context, tenant string) (float64, error) {
	v, err := r.client.Get(ctx, r.key(tenant)).Result()
	if err == redis.Nil {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return strconv.ParseFloat(v, 64)
}

func (r *Redis) Add(ctx context.Context, tenant string, usd float64) error {
	if usd <= 0 {
		return nil
	}
	k := r.key(tenant)
	pipe := r.client.TxPipeline()
	pipe.IncrByFloat(ctx, k, usd)
	pipe.Expire(ctx, k, 40*24*time.Hour)
	_, err := pipe.Exec(ctx)
	return err
}
