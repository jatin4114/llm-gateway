// Package config loads the gateway's YAML configuration. ${VAR} references are
// expanded from the environment so secrets never have to live in the file.
package config

import (
	"fmt"
	"os"
	"time"

	"gopkg.in/yaml.v3"
)

type Config struct {
	Server    ServerConfig     `yaml:"server"`
	Redis     RedisConfig      `yaml:"redis"`
	Cache     CacheConfig      `yaml:"cache"`
	Breaker   BreakerConfig    `yaml:"circuit_breaker"`
	Usage     UsageConfig      `yaml:"usage"`
	Providers []ProviderConfig `yaml:"providers"`
	Models    []ModelConfig    `yaml:"models"`
	Tenants   []TenantConfig   `yaml:"tenants"`
}

type ServerConfig struct {
	Addr            string        `yaml:"addr"`
	ReadTimeout     time.Duration `yaml:"read_timeout"`
	UpstreamTimeout time.Duration `yaml:"upstream_timeout"`
	// AttemptTimeout bounds one upstream attempt (whole response, or time to
	// first chunk for streams) so a hung provider triggers fallback instead of
	// consuming the whole request deadline.
	AttemptTimeout time.Duration `yaml:"attempt_timeout"`
	// AdminAddr serves /metrics and /admin/* on a separate port that is never
	// exposed through the public Service/Ingress.
	AdminAddr       string        `yaml:"admin_addr"`
	AdminToken      string        `yaml:"admin_token"`
	MaxBodyBytes    int64         `yaml:"max_body_bytes"`
	ShutdownTimeout time.Duration `yaml:"shutdown_timeout"`
	// DrainDelay: after SIGTERM, report not-ready this long before closing the
	// listener (Kubernetes needs a few seconds to remove the pod from endpoints).
	DrainDelay time.Duration `yaml:"drain_delay"`
}

// RedisConfig: when Addr is empty the gateway runs fully in-memory
// (single instance). With Redis, rate limits and cache are shared across replicas.
type RedisConfig struct {
	// URL (redis:// or rediss:// for TLS) takes precedence over Addr/Password/DB.
	URL      string `yaml:"url"`
	Addr     string `yaml:"addr"`
	Password string `yaml:"password"`
	DB       int    `yaml:"db"`
}

type CacheConfig struct {
	Enabled    bool          `yaml:"enabled"`
	TTL        time.Duration `yaml:"ttl"`
	MaxEntries int           `yaml:"max_entries"` // in-memory backend only
}

type BreakerConfig struct {
	FailureThreshold int           `yaml:"failure_threshold"`
	Cooldown         time.Duration `yaml:"cooldown"`
}

type UsageConfig struct {
	Sink       string `yaml:"sink"`   // "log" | "redis" | "none"
	Stream     string `yaml:"stream"` // redis stream name
	BufferSize int    `yaml:"buffer_size"`
}

type ProviderConfig struct {
	Name    string `yaml:"name"`
	Type    string `yaml:"type"` // openai | anthropic | mock
	BaseURL string `yaml:"base_url"`
	APIKey  string `yaml:"api_key"`
	// Mock-only knobs, used for demos and load tests.
	MockLatency     time.Duration `yaml:"mock_latency"`
	MockFailureRate float64       `yaml:"mock_failure_rate"`
}

type ModelConfig struct {
	Name     string         `yaml:"name"`     // alias clients send in "model"
	Strategy string         `yaml:"strategy"` // fallback | latency
	Targets  []TargetConfig `yaml:"targets"`
}

type TargetConfig struct {
	Provider string `yaml:"provider"`
	Model    string `yaml:"model"`
	// USD per 1M tokens; used for cost accounting only.
	InputPricePer1M  float64 `yaml:"input_price_per_1m"`
	OutputPricePer1M float64 `yaml:"output_price_per_1m"`
}

type TenantConfig struct {
	ID                string   `yaml:"id"`
	APIKeys           []string `yaml:"api_keys"`
	RequestsPerMinute int      `yaml:"requests_per_minute"`
	TokensPerMinute   int      `yaml:"tokens_per_minute"`
	MonthlyBudgetUSD  float64  `yaml:"monthly_budget_usd"` // 0 = no cap
	AllowedModels     []string `yaml:"allowed_models"`     // empty = all
}

func Load(path string) (*Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}
	return Parse([]byte(os.ExpandEnv(string(raw))))
}

func Parse(data []byte) (*Config, error) {
	var c Config
	if err := yaml.Unmarshal(data, &c); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}
	c.applyDefaults()
	if err := c.validate(); err != nil {
		return nil, err
	}
	return &c, nil
}

func (c *Config) applyDefaults() {
	if c.Server.Addr == "" {
		c.Server.Addr = ":8080"
	}
	if c.Server.ReadTimeout == 0 {
		c.Server.ReadTimeout = 30 * time.Second
	}
	if c.Server.UpstreamTimeout == 0 {
		c.Server.UpstreamTimeout = 120 * time.Second
	}
	if c.Server.AttemptTimeout == 0 {
		c.Server.AttemptTimeout = 60 * time.Second
	}
	if c.Server.AdminAddr == "" {
		c.Server.AdminAddr = ":9091"
	}
	if c.Server.MaxBodyBytes == 0 {
		c.Server.MaxBodyBytes = 4 << 20
	}
	if c.Server.ShutdownTimeout == 0 {
		c.Server.ShutdownTimeout = 20 * time.Second
	}
	if c.Cache.TTL == 0 {
		c.Cache.TTL = time.Hour
	}
	if c.Cache.MaxEntries == 0 {
		c.Cache.MaxEntries = 10_000
	}
	if c.Breaker.FailureThreshold == 0 {
		c.Breaker.FailureThreshold = 5
	}
	if c.Breaker.Cooldown == 0 {
		c.Breaker.Cooldown = 30 * time.Second
	}
	if c.Usage.Sink == "" {
		c.Usage.Sink = "log"
	}
	if c.Usage.Stream == "" {
		c.Usage.Stream = "llm:usage"
	}
	if c.Usage.BufferSize == 0 {
		c.Usage.BufferSize = 10_000
	}
	for i := range c.Models {
		if c.Models[i].Strategy == "" {
			c.Models[i].Strategy = "fallback"
		}
	}
}

func (c *Config) validate() error {
	providers := map[string]bool{}
	for _, p := range c.Providers {
		if p.Name == "" {
			return fmt.Errorf("provider with empty name")
		}
		switch p.Type {
		case "openai", "anthropic", "mock":
		default:
			return fmt.Errorf("provider %q: unknown type %q", p.Name, p.Type)
		}
		if providers[p.Name] {
			return fmt.Errorf("duplicate provider %q", p.Name)
		}
		providers[p.Name] = true
	}
	for _, m := range c.Models {
		if len(m.Targets) == 0 {
			return fmt.Errorf("model %q has no targets", m.Name)
		}
		if m.Strategy != "fallback" && m.Strategy != "latency" {
			return fmt.Errorf("model %q: unknown strategy %q", m.Name, m.Strategy)
		}
		for _, t := range m.Targets {
			if !providers[t.Provider] {
				return fmt.Errorf("model %q references unknown provider %q", m.Name, t.Provider)
			}
		}
	}
	keys := map[string]bool{}
	for _, t := range c.Tenants {
		if t.ID == "" {
			return fmt.Errorf("tenant with empty id")
		}
		for _, k := range t.APIKeys {
			if k == "" {
				return fmt.Errorf("tenant %q has an empty api key (unset env var?)", t.ID)
			}
			if keys[k] {
				return fmt.Errorf("api key reused across tenants")
			}
			keys[k] = true
		}
	}
	if len(c.Tenants) == 0 {
		return fmt.Errorf("at least one tenant is required")
	}
	return nil
}
