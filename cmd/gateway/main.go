// Command gateway runs the LLM gateway HTTP server.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"github.com/jatin4114/llm-gateway/internal/auth"
	"github.com/jatin4114/llm-gateway/internal/budget"
	"github.com/jatin4114/llm-gateway/internal/cache"
	"github.com/jatin4114/llm-gateway/internal/config"
	"github.com/jatin4114/llm-gateway/internal/metrics"
	"github.com/jatin4114/llm-gateway/internal/provider"
	"github.com/jatin4114/llm-gateway/internal/ratelimit"
	"github.com/jatin4114/llm-gateway/internal/router"
	"github.com/jatin4114/llm-gateway/internal/server"
	"github.com/jatin4114/llm-gateway/internal/telemetry"
	"github.com/jatin4114/llm-gateway/internal/usage"
)

// version is set at build time: -ldflags "-X main.version=v1.2.3"
var version = "dev"

func main() {
	cfgPath := flag.String("config", envOr("GATEWAY_CONFIG", "config.dev.yaml"), "path to config file")
	flag.Parse()
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(*cfgPath, log); err != nil {
		log.Error("fatal", "err", err)
		os.Exit(1)
	}
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func buildProviders(cfg *config.Config) map[string]provider.Provider {
	// One shared transport: connection pooling to each upstream is what keeps
	// per-request overhead low at high RPS.
	transport := &http.Transport{
		Proxy:               http.ProxyFromEnvironment,
		DialContext:         (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConns:        1000,
		MaxIdleConnsPerHost: 200,
		IdleConnTimeout:     90 * time.Second,
		TLSHandshakeTimeout: 5 * time.Second,
		ForceAttemptHTTP2:   true,
	}
	// No client-level timeout: streams can legitimately run for minutes; each
	// request's context carries the deadline instead.
	// otelhttp propagates trace context upstream and records client spans.
	client := &http.Client{Transport: otelhttp.NewTransport(transport)}
	out := map[string]provider.Provider{}
	for _, p := range cfg.Providers {
		switch p.Type {
		case "openai":
			out[p.Name] = provider.NewOpenAI(p.Name, p.BaseURL, p.APIKey, client)
		case "anthropic":
			out[p.Name] = provider.NewAnthropic(p.Name, p.BaseURL, p.APIKey, client)
		case "mock":
			out[p.Name] = provider.NewMock(p.Name, p.MockLatency, p.MockFailureRate)
		}
	}
	return out
}

func run(cfgPath string, log *slog.Logger) error {
	cfg, err := config.Load(cfgPath)
	if err != nil {
		return err
	}

	shutdownTracing, tracing, err := telemetry.Setup(context.Background(), "llm-gateway", version)
	if err != nil {
		return fmt.Errorf("tracing: %w", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		shutdownTracing(ctx)
	}()

	var draining atomic.Bool
	var (
		spend     budget.Tracker = budget.NewMemory()
		rdb       *redis.Client
		limiter   ratelimit.Limiter = ratelimit.NewMemory()
		respCache cache.Cache
		sink      usage.Sink
		ready     func(context.Context) error
	)
	if cfg.Redis.URL != "" || cfg.Redis.Addr != "" {
		opts := &redis.Options{Addr: cfg.Redis.Addr, Password: cfg.Redis.Password, DB: cfg.Redis.DB}
		if cfg.Redis.URL != "" {
			if opts, err = redis.ParseURL(cfg.Redis.URL); err != nil {
				return fmt.Errorf("redis.url: %w", err)
			}
		}
		rdb = redis.NewClient(opts)
		defer rdb.Close()
		limiter = ratelimit.NewRedis(rdb)
		spend = budget.NewRedis(rdb)
		ready = func(ctx context.Context) error { return rdb.Ping(ctx).Err() }
		log.Info("using redis", "addr", opts.Addr)
	} else {
		log.Warn("no redis configured: rate limits and cache are per-instance")
	}
	if cfg.Cache.Enabled {
		if rdb != nil {
			respCache = cache.NewRedis(rdb)
		} else {
			respCache = cache.NewMemory(cfg.Cache.MaxEntries)
		}
	}
	switch cfg.Usage.Sink {
	case "redis":
		if rdb == nil {
			return errors.New("usage.sink=redis requires redis.addr")
		}
		sink = usage.RedisStreamSink{Client: rdb, Stream: cfg.Usage.Stream, MaxLen: 1_000_000}
	case "none":
		sink = usage.NopSink{}
	default:
		sink = usage.LogSink{Log: log}
	}
	emitter := usage.NewEmitter(sink, cfg.Usage.BufferSize, log)

	m := metrics.New()
	m.Registry.MustRegister(
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "gateway_build_info", Help: "Build version.",
			ConstLabels: prometheus.Labels{"version": version}}, func() float64 { return 1 }),
		prometheus.NewCounterFunc(prometheus.CounterOpts{Name: "gateway_usage_events_dropped_total",
			Help: "Usage events dropped because the sink was slow or down."}, func() float64 { return float64(emitter.Dropped()) }),
	)
	// Readiness fails while draining so the load balancer stops sending new
	// requests before the listener closes.
	readyFn := func(ctx context.Context) error {
		if draining.Load() {
			return errors.New("draining")
		}
		if ready != nil {
			return ready(ctx)
		}
		return nil
	}
	observe := func(t *router.Target, err error, d time.Duration) {
		outcome := "success"
		switch {
		case err == nil:
		case errors.Is(err, context.Canceled):
			outcome = "canceled"
		case provider.IsRetriable(err):
			outcome = "error"
		default:
			outcome = "rejected"
		}
		m.Upstream.WithLabelValues(t.Provider.Name(), t.Model, outcome).Inc()
		m.UpstreamDuration.WithLabelValues(t.Provider.Name(), t.Model).Observe(d.Seconds())
		m.BreakerState.WithLabelValues(t.Key()).Set(float64(t.Breaker.State()))
	}
	rt := router.New(cfg, buildProviders(cfg), observe)

	srv := server.New(server.Deps{
		Config: cfg, Router: rt, Auth: auth.NewStore(cfg.Tenants), Limiter: limiter,
		Cache: respCache, Budget: spend, Usage: emitter, Metrics: m, Log: log, Ready: readyFn,
	})
	handler := otelhttp.NewHandler(server.AccessLog(log, srv), "gateway",
		otelhttp.WithFilter(func(r *http.Request) bool { return r.URL.Path != "/healthz" && r.URL.Path != "/readyz" }))
	httpSrv := &http.Server{
		Addr:              cfg.Server.Addr,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       cfg.Server.ReadTimeout,
		IdleTimeout:       120 * time.Second,
		// No WriteTimeout: it would cut long-running streams.
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	adminSrv := &http.Server{Addr: cfg.Server.AdminAddr, Handler: srv.AdminHandler(), ReadHeaderTimeout: 5 * time.Second}
	errCh := make(chan error, 2)
	go func() {
		log.Info("gateway listening", "addr", cfg.Server.Addr, "admin_addr", cfg.Server.AdminAddr,
			"version", version, "tracing", tracing, "models", rt.Models())
		errCh <- httpSrv.ListenAndServe()
	}()
	go func() { errCh <- adminSrv.ListenAndServe() }()

	select {
	case err := <-errCh:
		if !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("listen: %w", err)
		}
	case <-ctx.Done():
		draining.Store(true)
		log.Info("shutting down", "drain_delay", cfg.Server.DrainDelay)
		time.Sleep(cfg.Server.DrainDelay) // let endpoints/LB observe readiness=false
		shutCtx, cancel := context.WithTimeout(context.Background(), cfg.Server.ShutdownTimeout)
		defer cancel()
		if err := httpSrv.Shutdown(shutCtx); err != nil {
			log.Warn("forced shutdown", "err", err)
		}
		adminSrv.Shutdown(shutCtx)
	}
	emitter.Close() // flush remaining usage events
	log.Info("stopped", "usage_events_dropped", emitter.Dropped())
	return nil
}
