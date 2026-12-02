package usage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
)

// Aggregator is the usage-worker's core: it reads events from the Redis Stream
// via a consumer group (so N workers share the load and crashed workers'
// messages get reclaimed) and rolls them up into per-tenant daily counters.
//
// Delivery is at-least-once, so the rollup script first claims the event's
// request_id with SET NX: a redelivered event is acknowledged but never
// counted twice.
type Aggregator struct {
	Client   *redis.Client
	Stream   string
	Group    string
	Consumer string
	Log      *slog.Logger

	Processed, Duplicates, Failures, Malformed atomic.Int64
}

var rollupScript = redis.NewScript(`
if redis.call('SET', KEYS[1], '1', 'NX', 'EX', 172800) == false then
  return 0
end
local day = KEYS[2]
local model = 'model:' .. ARGV[1] .. ':'
redis.call('HINCRBY', day, 'requests', 1)
redis.call('HINCRBY', day, 'prompt_tokens', ARGV[2])
redis.call('HINCRBY', day, 'completion_tokens', ARGV[3])
redis.call('HINCRBYFLOAT', day, 'cost_usd', ARGV[4])
redis.call('HINCRBY', day, 'errors', ARGV[5])
redis.call('HINCRBY', day, 'cache_hits', ARGV[6])
redis.call('HINCRBY', day, model .. 'requests', 1)
redis.call('HINCRBY', day, model .. 'tokens', ARGV[2] + ARGV[3])
redis.call('HINCRBYFLOAT', day, model .. 'cost_usd', ARGV[4])
redis.call('EXPIRE', day, 7776000)
redis.call('SADD', KEYS[3], ARGV[7])
return 1
`)

func DayKey(tenant string, day time.Time) string {
	return "usage:" + tenant + ":" + day.UTC().Format("2006-01-02")
}

func b2i(b bool) int {
	if b {
		return 1
	}
	return 0
}

// Apply rolls one event into the aggregates. Returns false for duplicates.
func Apply(ctx context.Context, client redis.Scripter, ev Event) (bool, error) {
	errFlag := b2i(ev.Status >= 400)
	keys := []string{"usage:seen:" + ev.RequestID, DayKey(ev.Tenant, ev.Timestamp), "usage:days:" + ev.Tenant}
	n, err := rollupScript.Run(ctx, client, keys,
		ev.Model, ev.PromptTokens, ev.CompletionTokens,
		strconv.FormatFloat(ev.CostUSD, 'f', -1, 64), errFlag, b2i(ev.CacheHit),
		ev.Timestamp.UTC().Format("2006-01-02"),
	).Int()
	return n == 1, err
}

func (a *Aggregator) ensureGroup(ctx context.Context) error {
	err := a.Client.XGroupCreateMkStream(ctx, a.Stream, a.Group, "0").Err()
	if err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
		return err
	}
	return nil
}

func (a *Aggregator) handle(ctx context.Context, msgs []redis.XMessage) {
	for _, m := range msgs {
		raw, _ := m.Values["event"].(string)
		var ev Event
		if err := json.Unmarshal([]byte(raw), &ev); err != nil || ev.RequestID == "" {
			a.Malformed.Add(1)
			a.Log.Warn("dropping malformed usage event", "id", m.ID, "err", err)
		} else if counted, err := Apply(ctx, a.Client, ev); err != nil {
			a.Failures.Add(1)
			a.Log.Error("apply usage event", "id", m.ID, "err", err)
			continue // leave pending; reclaimed on the next pass
		} else if counted {
			a.Processed.Add(1)
		} else {
			a.Duplicates.Add(1)
		}
		a.Client.XAck(ctx, a.Stream, a.Group, m.ID)
	}
}

// Run consumes until ctx is cancelled.
func (a *Aggregator) Run(ctx context.Context) error {
	if err := a.ensureGroup(ctx); err != nil {
		return fmt.Errorf("create consumer group: %w", err)
	}
	lastReclaim := time.Time{}
	for ctx.Err() == nil {
		// Periodically take over messages another (dead) worker read but never acked.
		if time.Since(lastReclaim) > 30*time.Second {
			lastReclaim = time.Now()
			msgs, _, err := a.Client.XAutoClaim(ctx, &redis.XAutoClaimArgs{
				Stream: a.Stream, Group: a.Group, Consumer: a.Consumer,
				MinIdle: time.Minute, Start: "0-0", Count: 500,
			}).Result()
			if err == nil && len(msgs) > 0 {
				a.handle(ctx, msgs)
			}
		}
		streams, err := a.Client.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group: a.Group, Consumer: a.Consumer,
			Streams: []string{a.Stream, ">"}, Count: 500, Block: 2 * time.Second,
		}).Result()
		if errors.Is(err, redis.Nil) || ctx.Err() != nil {
			continue
		}
		if err != nil {
			a.Log.Error("xreadgroup", "err", err)
			time.Sleep(time.Second)
			continue
		}
		for _, s := range streams {
			a.handle(ctx, s.Messages)
		}
	}
	return nil
}

// DailyUsage is the read model the usage API serves.
type DailyUsage struct {
	Day              string                    `json:"day"`
	Requests         int64                     `json:"requests"`
	PromptTokens     int64                     `json:"prompt_tokens"`
	CompletionTokens int64                     `json:"completion_tokens"`
	CostUSD          float64                   `json:"cost_usd"`
	Errors           int64                     `json:"errors"`
	CacheHits        int64                     `json:"cache_hits"`
	Models           map[string]map[string]any `json:"models"`
}

func Query(ctx context.Context, client redis.Cmdable, tenant string, day time.Time) (DailyUsage, error) {
	h, err := client.HGetAll(ctx, DayKey(tenant, day)).Result()
	if err != nil {
		return DailyUsage{}, err
	}
	d := DailyUsage{Day: day.UTC().Format("2006-01-02"), Models: map[string]map[string]any{}}
	atoi := func(s string) int64 { n, _ := strconv.ParseInt(s, 10, 64); return n }
	for k, v := range h {
		switch k {
		case "requests":
			d.Requests = atoi(v)
		case "prompt_tokens":
			d.PromptTokens = atoi(v)
		case "completion_tokens":
			d.CompletionTokens = atoi(v)
		case "cost_usd":
			d.CostUSD, _ = strconv.ParseFloat(v, 64)
		case "errors":
			d.Errors = atoi(v)
		case "cache_hits":
			d.CacheHits = atoi(v)
		default:
			rest, ok := strings.CutPrefix(k, "model:")
			if !ok {
				continue
			}
			i := strings.LastIndex(rest, ":")
			if i < 0 {
				continue
			}
			model, field := rest[:i], rest[i+1:]
			if d.Models[model] == nil {
				d.Models[model] = map[string]any{}
			}
			if field == "cost_usd" {
				f, _ := strconv.ParseFloat(v, 64)
				d.Models[model][field] = f
			} else {
				d.Models[model][field] = atoi(v)
			}
		}
	}
	return d, nil
}
