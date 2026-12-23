// Package router maps a client-facing model alias to an ordered list of
// upstream targets and executes requests with fallback and circuit breaking.
package router

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/jatin4114/llm-gateway/internal/config"
	"github.com/jatin4114/llm-gateway/internal/provider"
	"github.com/jatin4114/llm-gateway/internal/types"
)

var (
	ErrUnknownModel     = errors.New("unknown model")
	ErrNoHealthyTargets = errors.New("no healthy upstream targets")
)

// Target is one (provider, upstream model) pair plus its live health state.
type Target struct {
	Provider         provider.Provider
	Model            string
	InputPricePer1M  float64
	OutputPricePer1M float64
	Breaker          *Breaker

	mu         sync.Mutex
	ewmaMillis float64 // smoothed latency, 0 = never measured
}

func (t *Target) Key() string { return t.Provider.Name() + "/" + t.Model }

func (t *Target) observeLatency(d time.Duration) {
	const alpha = 0.2
	ms := float64(d.Milliseconds())
	t.mu.Lock()
	if t.ewmaMillis == 0 {
		t.ewmaMillis = ms
	} else {
		t.ewmaMillis = alpha*ms + (1-alpha)*t.ewmaMillis
	}
	t.mu.Unlock()
}

func (t *Target) latency() float64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.ewmaMillis
}

// Cost returns the USD cost of a request on this target.
func (t *Target) Cost(u types.Usage) float64 {
	return (float64(u.PromptTokens)*t.InputPricePer1M + float64(u.CompletionTokens)*t.OutputPricePer1M) / 1e6
}

type Route struct {
	Alias    string
	Strategy string
	Targets  []*Target
}

// Observer receives one call per upstream attempt (for metrics).
type Observer func(t *Target, err error, d time.Duration)

type Router struct {
	providers map[string]provider.Provider
	routes    map[string]*Route
	breakerFn func() *Breaker
	observe   Observer
	// attemptTimeout bounds one upstream attempt; 0 disables it.
	attemptTimeout time.Duration

	mu          sync.Mutex
	passthrough map[string]*Target // lazily created "provider/model" targets
}

func New(cfg *config.Config, providers map[string]provider.Provider, observe Observer) *Router {
	newBreaker := func() *Breaker { return NewBreaker(cfg.Breaker.FailureThreshold, cfg.Breaker.Cooldown) }
	if observe == nil {
		observe = func(*Target, error, time.Duration) {}
	}
	r := &Router{
		providers:      providers,
		routes:         map[string]*Route{},
		breakerFn:      newBreaker,
		observe:        observe,
		attemptTimeout: cfg.Server.AttemptTimeout,
		passthrough:    map[string]*Target{},
	}
	// Targets are shared by key so two aliases pointing at the same upstream
	// share one breaker: if it's down, it's down for everyone.
	shared := map[string]*Target{}
	for _, m := range cfg.Models {
		route := &Route{Alias: m.Name, Strategy: m.Strategy}
		for _, tc := range m.Targets {
			key := tc.Provider + "/" + tc.Model
			t, ok := shared[key]
			if !ok {
				t = &Target{
					Provider: providers[tc.Provider], Model: tc.Model,
					InputPricePer1M: tc.InputPricePer1M, OutputPricePer1M: tc.OutputPricePer1M,
					Breaker: newBreaker(),
				}
				shared[key] = t
				r.passthrough[key] = t
			}
			route.Targets = append(route.Targets, t)
		}
		r.routes[m.Name] = route
	}
	return r
}

// Models lists the aliases clients can request.
func (r *Router) Models() []string {
	out := make([]string, 0, len(r.routes))
	for name := range r.routes {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// Resolve finds the route for a model name: a configured alias, or
// "provider/upstream-model" to address one upstream directly.
func (r *Router) Resolve(model string) (*Route, error) {
	if route, ok := r.routes[model]; ok {
		return route, nil
	}
	provName, upstream, ok := strings.Cut(model, "/")
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrUnknownModel, model)
	}
	p, ok := r.providers[provName]
	if !ok || upstream == "" {
		return nil, fmt.Errorf("%w: %q", ErrUnknownModel, model)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	t, ok := r.passthrough[model]
	if !ok {
		t = &Target{Provider: p, Model: upstream, Breaker: r.breakerFn()}
		r.passthrough[model] = t
	}
	return &Route{Alias: model, Strategy: "fallback", Targets: []*Target{t}}, nil
}

// Targets returns every known target (for health/metrics endpoints).
func (r *Router) Targets() []*Target {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]*Target, 0, len(r.passthrough))
	for _, t := range r.passthrough {
		out = append(out, t)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key() < out[j].Key() })
	return out
}

func (r *Router) order(route *Route) []*Target {
	targets := append([]*Target(nil), route.Targets...)
	if route.Strategy == "latency" {
		// Unmeasured targets (0) sort first so every target gets explored.
		sort.SliceStable(targets, func(i, j int) bool { return targets[i].latency() < targets[j].latency() })
	}
	return targets
}

// Result describes which target finally served the request.
type Result struct {
	Target   *Target
	Attempts int
}

func (r *Router) record(ctx context.Context, t *Target, err error, d time.Duration) {
	r.observe(t, err, d)
	switch {
	case err == nil:
		t.Breaker.Success()
		t.observeLatency(d)
	case errors.Is(err, context.Canceled) || ctx.Err() != nil:
		// The client left or its own deadline passed: says nothing about the target.
		t.Breaker.Release()
	case provider.IsRetriable(err):
		t.Breaker.Failure()
	default:
		// 4xx: the request is bad, the target is fine.
		t.Breaker.Success()
	}
}

// try runs fn against targets in strategy order until one succeeds or a
// non-retriable error occurs.
var tracer = otel.Tracer("github.com/jatin4114/llm-gateway/router")

func (r *Router) try(ctx context.Context, route *Route, fn func(context.Context, *Target) error) (Result, error) {
	var lastErr error
	attempts := 0
	for _, t := range r.order(route) {
		if !t.Breaker.Allow() {
			continue
		}
		attempts++
		actx, span := tracer.Start(ctx, "upstream "+t.Provider.Name(), trace.WithSpanKind(trace.SpanKindClient),
			trace.WithAttributes(
				attribute.String("gen_ai.system", t.Provider.Name()),
				attribute.String("gen_ai.request.model", t.Model),
				attribute.Int("gateway.attempt", attempts),
			))
		start := time.Now()
		err := fn(actx, t)
		r.record(ctx, t, err, time.Since(start))
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		}
		span.End()
		if err == nil {
			return Result{Target: t, Attempts: attempts}, nil
		}
		lastErr = err
		if !provider.IsRetriable(err) || ctx.Err() != nil {
			return Result{Target: t, Attempts: attempts}, err
		}
	}
	if lastErr == nil {
		lastErr = ErrNoHealthyTargets
	}
	return Result{Attempts: attempts}, lastErr
}

func (r *Router) Chat(ctx context.Context, route *Route, req *types.ChatRequest) (*types.ChatResponse, Result, error) {
	var resp *types.ChatResponse
	res, err := r.try(ctx, route, func(ctx context.Context, t *Target) error {
		upstream := req.Clone()
		upstream.Model = t.Model
		actx, cancel := ctx, context.CancelFunc(func() {})
		if r.attemptTimeout > 0 {
			actx, cancel = context.WithTimeout(ctx, r.attemptTimeout)
		}
		defer cancel()
		var err error
		resp, err = t.Provider.Chat(actx, upstream)
		if err != nil && ctx.Err() == nil && actx.Err() != nil {
			return attemptTimeoutError(t)
		}
		return err
	})
	return resp, res, err
}

func attemptTimeoutError(t *Target) error {
	return &provider.Error{Provider: t.Provider.Name(), StatusCode: http.StatusGatewayTimeout, Message: "attempt timed out", Retriable: true}
}

// ChatStream opens a stream with fallback. Fallback is only safe before the
// client has seen any bytes, so we read the first chunk here: if the upstream
// dies before producing it, we transparently move to the next target.
func (r *Router) ChatStream(ctx context.Context, route *Route, req *types.ChatRequest) (provider.Stream, Result, error) {
	var stream provider.Stream
	res, err := r.try(ctx, route, func(ctx context.Context, t *Target) error {
		upstream := req.Clone()
		upstream.Model = t.Model
		// The stream must outlive this function, so the timeout only covers
		// connect + first chunk: a timer cancels the attempt unless stopped.
		sctx, cancel := context.WithCancel(ctx)
		var timer *time.Timer
		if r.attemptTimeout > 0 {
			timer = time.AfterFunc(r.attemptTimeout, cancel)
		}
		// fired reports (once) whether the timer already cancelled the attempt.
		fired := func() bool { return timer != nil && !timer.Stop() }
		fail := func(err error, timerFired bool) error {
			cancel()
			if ctx.Err() != nil {
				return ctx.Err() // the client/request deadline ended it
			}
			if timerFired {
				return attemptTimeoutError(t)
			}
			return err
		}
		s, err := t.Provider.ChatStream(sctx, upstream)
		if err != nil {
			return fail(err, fired())
		}
		first, err := s.Recv()
		timerFired := fired()
		if (err != nil && err != io.EOF) || timerFired {
			s.Close()
			return fail(err, timerFired)
		}
		stream = &peekedStream{Stream: s, first: first, firstErr: err, cancel: cancel}
		return nil
	})
	return stream, res, err
}

type peekedStream struct {
	provider.Stream
	first    *types.StreamChunk
	firstErr error
	used     bool
	cancel   context.CancelFunc
}

func (p *peekedStream) Close() error {
	err := p.Stream.Close()
	p.cancel()
	return err
}

func (p *peekedStream) Recv() (*types.StreamChunk, error) {
	if !p.used {
		p.used = true
		if p.firstErr != nil {
			return nil, p.firstErr
		}
		return p.first, nil
	}
	return p.Stream.Recv()
}
