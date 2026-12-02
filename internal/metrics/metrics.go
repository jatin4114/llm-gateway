// Package metrics defines the gateway's Prometheus metrics.
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

type Metrics struct {
	Registry         *prometheus.Registry
	Requests         *prometheus.CounterVec
	RequestDuration  *prometheus.HistogramVec
	TTFT             *prometheus.HistogramVec
	Upstream         *prometheus.CounterVec
	UpstreamDuration *prometheus.HistogramVec
	Tokens           *prometheus.CounterVec
	Cost             *prometheus.CounterVec
	CacheLookups     *prometheus.CounterVec
	RateLimited      *prometheus.CounterVec
	Fallbacks        *prometheus.CounterVec
	BreakerState     *prometheus.GaugeVec
	InFlight         prometheus.Gauge
}

func New() *Metrics {
	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	latency := []float64{.05, .1, .25, .5, 1, 2, 4, 8, 15, 30, 60, 120}
	m := &Metrics{
		Registry: reg,
		Requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gateway_requests_total", Help: "Client requests by model alias and HTTP status.",
		}, []string{"model", "status"}),
		RequestDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "gateway_request_duration_seconds", Help: "End-to-end request latency.", Buckets: latency,
		}, []string{"model", "stream"}),
		TTFT: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "gateway_time_to_first_token_seconds", Help: "Time until the first streamed token reached the client.", Buckets: latency,
		}, []string{"model"}),
		Upstream: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gateway_upstream_requests_total", Help: "Upstream attempts by target and outcome.",
		}, []string{"provider", "model", "outcome"}),
		UpstreamDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "gateway_upstream_duration_seconds", Help: "Upstream attempt latency (TTFT for streams).", Buckets: latency,
		}, []string{"provider", "model"}),
		Tokens: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gateway_tokens_total", Help: "Tokens processed.",
		}, []string{"tenant", "model", "type"}),
		Cost: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gateway_cost_usd_total", Help: "Estimated upstream spend in USD.",
		}, []string{"tenant", "model"}),
		CacheLookups: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gateway_cache_lookups_total", Help: "Response cache lookups.",
		}, []string{"result"}),
		RateLimited: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gateway_rate_limited_total", Help: "Requests rejected by rate limits.",
		}, []string{"tenant", "limit"}),
		Fallbacks: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gateway_fallbacks_total", Help: "Requests served by a non-primary target.",
		}, []string{"model"}),
		BreakerState: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "gateway_circuit_breaker_state", Help: "0=closed 1=open 2=half_open.",
		}, []string{"target"}),
		InFlight: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "gateway_in_flight_requests", Help: "Requests currently being served.",
		}),
	}
	reg.MustRegister(m.Requests, m.RequestDuration, m.TTFT, m.Upstream, m.UpstreamDuration,
		m.Tokens, m.Cost, m.CacheLookups, m.RateLimited, m.Fallbacks, m.BreakerState, m.InFlight)
	return m
}
