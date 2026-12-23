package router

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/jatin4114/llm-gateway/internal/config"
	"github.com/jatin4114/llm-gateway/internal/provider"
	"github.com/jatin4114/llm-gateway/internal/types"
)

// stubProvider fails with a configurable error.
type stubProvider struct {
	*provider.Mock
	err error
}

func (s *stubProvider) Chat(ctx context.Context, r *types.ChatRequest) (*types.ChatResponse, error) {
	if s.err != nil {
		s.Mock.Chat(ctx, r) // count the call
		return nil, s.err
	}
	return s.Mock.Chat(ctx, r)
}

func setup(t *testing.T, primaryErr error) (*Router, *stubProvider, *provider.Mock) {
	t.Helper()
	cfg, err := config.Parse([]byte(`
circuit_breaker: {failure_threshold: 2, cooldown: 1h}
providers:
  - {name: a, type: mock}
  - {name: b, type: mock}
models:
  - name: m
    targets:
      - {provider: a, model: a-model}
      - {provider: b, model: b-model}
tenants: [{id: t, api_keys: [k]}]
`))
	if err != nil {
		t.Fatal(err)
	}
	a := &stubProvider{Mock: provider.NewMock("a", 0, 0), err: primaryErr}
	b := provider.NewMock("b", 0, 0)
	return New(cfg, map[string]provider.Provider{"a": a, "b": b}, nil), a, b
}

func req() *types.ChatRequest {
	return &types.ChatRequest{Model: "m", Messages: []types.ChatMessage{{Role: "user", Content: "hi"}}}
}

func TestFallbackOnRetriableError(t *testing.T) {
	r, _, b := setup(t, &provider.Error{Provider: "a", StatusCode: 503, Retriable: true})
	route, _ := r.Resolve("m")
	resp, res, err := r.Chat(context.Background(), route, req())
	if err != nil {
		t.Fatal(err)
	}
	if res.Target.Provider.Name() != "b" || res.Attempts != 2 {
		t.Fatalf("served by %s after %d attempts", res.Target.Provider.Name(), res.Attempts)
	}
	if resp.Model != "b-model" || b.Calls() != 1 {
		t.Fatalf("upstream model not rewritten: %q", resp.Model)
	}
}

func TestNoFallbackOnClientError(t *testing.T) {
	r, _, b := setup(t, &provider.Error{Provider: "a", StatusCode: 400, Retriable: false})
	route, _ := r.Resolve("m")
	_, _, err := r.Chat(context.Background(), route, req())
	var pe *provider.Error
	if !errors.As(err, &pe) || pe.StatusCode != 400 {
		t.Fatalf("want 400 passthrough, got %v", err)
	}
	if b.Calls() != 0 {
		t.Fatal("bad request must not be retried on another provider")
	}
}

func TestBreakerSkipsDeadTarget(t *testing.T) {
	r, a, _ := setup(t, &provider.Error{Provider: "a", StatusCode: 500, Retriable: true})
	route, _ := r.Resolve("m")
	for i := 0; i < 5; i++ {
		if _, _, err := r.Chat(context.Background(), route, req()); err != nil {
			t.Fatal(err)
		}
	}
	// threshold 2: a is tried twice, then skipped for the cooldown.
	if a.Calls() != 2 {
		t.Fatalf("dead provider called %d times, want 2", a.Calls())
	}
}

func TestAllTargetsDown(t *testing.T) {
	r, _, _ := setup(t, nil)
	route, _ := r.Resolve("m")
	for _, tg := range route.Targets {
		tg.Breaker.Failure()
		tg.Breaker.Failure()
	}
	_, _, err := r.Chat(context.Background(), route, req())
	if !errors.Is(err, ErrNoHealthyTargets) {
		t.Fatalf("got %v", err)
	}
}

func TestPassthroughAndUnknown(t *testing.T) {
	r, _, _ := setup(t, nil)
	route, err := r.Resolve("b/some-model")
	if err != nil || route.Targets[0].Model != "some-model" {
		t.Fatalf("passthrough: %v", err)
	}
	if _, err := r.Resolve("nope"); !errors.Is(err, ErrUnknownModel) {
		t.Fatalf("got %v", err)
	}
	if _, err := r.Resolve("zzz/x"); !errors.Is(err, ErrUnknownModel) {
		t.Fatalf("got %v", err)
	}
}

func TestStreamFallsBackBeforeFirstChunk(t *testing.T) {
	r, _, _ := setup(t, nil)
	route, _ := r.Resolve("m")
	route.Targets[0].Provider.(*stubProvider).Mock.FailNext.Store(1)
	s, res, err := r.ChatStream(context.Background(), route, req())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if res.Target.Provider.Name() != "b" {
		t.Fatalf("served by %s", res.Target.Provider.Name())
	}
	var text string
	for {
		c, err := s.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		for _, ch := range c.Choices {
			text += ch.Delta.Content
		}
	}
	if text != "echo: hi" {
		t.Fatalf("stream text %q", text)
	}
}

// hangingProvider never answers until its context is cancelled.
type hangingProvider struct{ *provider.Mock }

func (h hangingProvider) Chat(ctx context.Context, _ *types.ChatRequest) (*types.ChatResponse, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func (h hangingProvider) ChatStream(ctx context.Context, _ *types.ChatRequest) (provider.Stream, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestAttemptTimeoutFallsBack(t *testing.T) {
	cfg, _ := config.Parse([]byte(`
server: {attempt_timeout: 50ms}
providers: [{name: hang, type: mock}, {name: ok, type: mock}]
models: [{name: m, targets: [{provider: hang, model: h}, {provider: ok, model: o}]}]
tenants: [{id: t, api_keys: [k]}]
`))
	r := New(cfg, map[string]provider.Provider{
		"hang": hangingProvider{provider.NewMock("hang", 0, 0)},
		"ok":   provider.NewMock("ok", 0, 0),
	}, nil)
	route, _ := r.Resolve("m")

	start := time.Now()
	_, res, err := r.Chat(context.Background(), route, req())
	if err != nil || res.Target.Provider.Name() != "ok" {
		t.Fatalf("chat: err=%v", err)
	}
	s, res, err := r.ChatStream(context.Background(), route, req())
	if err != nil || res.Target.Provider.Name() != "ok" {
		t.Fatalf("stream: err=%v", err)
	}
	s.Close()
	if time.Since(start) > 2*time.Second {
		t.Fatal("hung provider was not cut off by attempt timeout")
	}
	// The hung target was charged a failure, not treated as a client cancel.
	if route.Targets[0].Breaker.failures != 2 {
		t.Fatalf("breaker failures = %d, want 2", route.Targets[0].Breaker.failures)
	}
}

func TestClientCancelDoesNotFallBack(t *testing.T) {
	cfg, _ := config.Parse([]byte(`
providers: [{name: hang, type: mock}, {name: ok, type: mock}]
models: [{name: m, targets: [{provider: hang, model: h}, {provider: ok, model: o}]}]
tenants: [{id: t, api_keys: [k]}]
`))
	ok := provider.NewMock("ok", 0, 0)
	r := New(cfg, map[string]provider.Provider{"hang": hangingProvider{provider.NewMock("hang", 0, 0)}, "ok": ok}, nil)
	route, _ := r.Resolve("m")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if _, _, err := r.ChatStream(ctx, route, req()); err == nil {
		t.Fatal("expected error")
	}
	if ok.Calls() != 0 {
		t.Fatal("fell back after the client's own deadline expired")
	}
}

func TestBreakerHalfOpenSingleProbe(t *testing.T) {
	now := time.Unix(0, 0)
	b := NewBreaker(1, time.Second)
	b.now = func() time.Time { return now }
	b.Failure()
	if b.Allow() {
		t.Fatal("open breaker allowed request")
	}
	now = now.Add(2 * time.Second)
	if !b.Allow() {
		t.Fatal("probe not allowed after cooldown")
	}
	if b.Allow() {
		t.Fatal("second concurrent probe allowed")
	}
	b.Failure()
	if b.State() != Open {
		t.Fatal("failed probe should reopen")
	}
	now = now.Add(2 * time.Second)
	b.Allow()
	b.Success()
	if b.State() != Closed || !b.Allow() {
		t.Fatal("successful probe should close")
	}
}

func TestLatencyStrategyPrefersFaster(t *testing.T) {
	r, _, _ := setup(t, nil)
	route, _ := r.Resolve("m")
	route.Strategy = "latency"
	route.Targets[0].observeLatency(500 * time.Millisecond)
	route.Targets[1].observeLatency(50 * time.Millisecond)
	if got := r.order(route)[0].Provider.Name(); got != "b" {
		t.Fatalf("latency strategy picked %s", got)
	}
}
