package ratelimit

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// The bucket update runs as one Lua script so concurrent replicas can't race
// between read and write. Redis's own clock (TIME) is used so replica clock
// skew doesn't matter.
var bucketScript = redis.NewScript(`
local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local cost = tonumber(ARGV[2])
local mode = ARGV[3]
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local rate = capacity / 60000.0
local data = redis.call('HMGET', key, 'tokens', 'ts')
local tokens = tonumber(data[1])
local ts = tonumber(data[2])
if tokens == nil then
  tokens = capacity
  ts = now
end
tokens = math.min(capacity, tokens + (now - ts) * rate)
local allowed = 1
local retry = 0
if mode == 'take' then
  local need = math.min(cost, capacity)
  if tokens >= need then
    tokens = tokens - cost
  else
    allowed = 0
    retry = math.ceil((need - tokens) / rate)
  end
else
  tokens = math.min(capacity, tokens - cost)
end
redis.call('HSET', key, 'tokens', tostring(tokens), 'ts', tostring(now))
redis.call('PEXPIRE', key, 120000)
return {allowed, tostring(tokens), retry}
`)

type Redis struct {
	client redis.Scripter
	prefix string
}

func NewRedis(client redis.Scripter) *Redis {
	return &Redis{client: client, prefix: "rl:"}
}

func (r *Redis) run(ctx context.Context, key string, perMinute, cost int, mode string) ([]any, error) {
	res, err := bucketScript.Run(ctx, r.client, []string{r.prefix + key}, perMinute, cost, mode).Slice()
	if err != nil {
		return nil, fmt.Errorf("ratelimit script: %w", err)
	}
	return res, nil
}

func (r *Redis) Take(ctx context.Context, key string, perMinute, cost int) (Decision, error) {
	if perMinute <= 0 {
		return Decision{Allowed: true, Remaining: -1}, nil
	}
	res, err := r.run(ctx, key, perMinute, cost, "take")
	if err != nil {
		return Decision{}, err
	}
	allowed, _ := res[0].(int64)
	tokens, _ := strconv.ParseFloat(fmt.Sprint(res[1]), 64)
	retryMs, _ := res[2].(int64)
	d := Decision{Allowed: allowed == 1, RetryAfter: time.Duration(retryMs) * time.Millisecond}
	if d.Allowed && tokens > 0 {
		d.Remaining = int(tokens)
	}
	return d, nil
}

func (r *Redis) Adjust(ctx context.Context, key string, perMinute, delta int) error {
	if perMinute <= 0 || delta == 0 {
		return nil
	}
	_, err := r.run(ctx, key, perMinute, delta, "adjust")
	return err
}
