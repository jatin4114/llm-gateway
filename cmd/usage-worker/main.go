// Command usage-worker consumes gateway usage events from a Redis Stream,
// rolls them up per tenant per day, and serves the aggregates over HTTP.
// Run several replicas: the consumer group splits the stream between them.
package main

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"

	"github.com/jatin4114/llm-gateway/internal/usage"
)

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	host, _ := os.Hostname()
	opts := &redis.Options{Addr: envOr("REDIS_ADDR", "localhost:6379"), Password: os.Getenv("REDIS_PASSWORD")}
	if u := os.Getenv("REDIS_URL"); u != "" {
		var err error
		if opts, err = redis.ParseURL(u); err != nil {
			log.Error("invalid REDIS_URL", "err", err)
			os.Exit(1)
		}
	}
	rdb := redis.NewClient(opts)
	defer rdb.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	agg := &usage.Aggregator{
		Client:   rdb,
		Stream:   envOr("USAGE_STREAM", "llm:usage"),
		Group:    envOr("USAGE_GROUP", "usage-aggregators"),
		Consumer: envOr("CONSUMER_NAME", host),
		Log:      log,
	}
	go func() {
		if err := agg.Run(ctx); err != nil {
			log.Error("aggregator stopped", "err", err)
			stop()
		}
	}()

	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector())
	for name, v := range map[string]*atomic.Int64{
		"processed": &agg.Processed, "duplicates": &agg.Duplicates, "failures": &agg.Failures, "malformed": &agg.Malformed,
	} {
		reg.MustRegister(prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "usage_worker_events_total", Help: "Usage events handled by outcome.",
			ConstLabels: prometheus.Labels{"outcome": name},
		}, func() float64 { return float64(v.Load()) }))
	}
	// Consumer-group lag: how far behind the stream the workers are.
	reg.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "usage_worker_pending_messages", Help: "Messages delivered to the group but not yet acked.",
	}, func() float64 {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		p, err := rdb.XPending(ctx, agg.Stream, agg.Group).Result()
		if err != nil {
			return -1
		}
		return float64(p.Count)
	}))

	adminToken := os.Getenv("ADMIN_TOKEN")
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if err := rdb.Ping(r.Context()).Err(); err != nil {
			http.Error(w, "redis: "+err.Error(), http.StatusServiceUnavailable)
			return
		}
		w.Write([]byte("ready"))
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok")) })
	mux.HandleFunc("GET /v1/usage", func(w http.ResponseWriter, r *http.Request) {
		if adminToken == "" || subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+adminToken)) != 1 {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		tenant := r.URL.Query().Get("tenant")
		if tenant == "" {
			http.Error(w, "tenant is required", http.StatusBadRequest)
			return
		}
		day := time.Now().UTC()
		if d := r.URL.Query().Get("day"); d != "" {
			parsed, err := time.Parse("2006-01-02", d)
			if err != nil {
				http.Error(w, "day must be YYYY-MM-DD", http.StatusBadRequest)
				return
			}
			day = parsed
		}
		out, err := usage.Query(r.Context(), rdb, tenant, day)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(out)
	})

	srv := &http.Server{Addr: envOr("ADDR", ":8090"), Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		<-ctx.Done()
		shut, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		srv.Shutdown(shut)
	}()
	log.Info("usage-worker listening", "addr", srv.Addr, "consumer", agg.Consumer)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Error("listen", "err", err)
		os.Exit(1)
	}
}
