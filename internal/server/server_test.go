package server

import (
	"bufio"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jatin4114/llm-gateway/internal/auth"
	"github.com/jatin4114/llm-gateway/internal/budget"
	"github.com/jatin4114/llm-gateway/internal/cache"
	"github.com/jatin4114/llm-gateway/internal/config"
	"github.com/jatin4114/llm-gateway/internal/metrics"
	"github.com/jatin4114/llm-gateway/internal/provider"
	"github.com/jatin4114/llm-gateway/internal/ratelimit"
	"github.com/jatin4114/llm-gateway/internal/router"
	"github.com/jatin4114/llm-gateway/internal/types"
	"github.com/jatin4114/llm-gateway/internal/usage"
)

type harness struct {
	srv   *httptest.Server
	sink  *usage.MemorySink
	usage *usage.Emitter
	flaky *provider.Mock
	good  *provider.Mock
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	cfg, err := config.Parse([]byte(`
cache: {enabled: true}
providers:
  - {name: flaky, type: mock}
  - {name: good, type: mock}
models:
  - name: fast
    targets: [{provider: good, model: good-1, input_price_per_1m: 1000000, output_price_per_1m: 0}]
  - name: resilient
    targets:
      - {provider: flaky, model: flaky-1}
      - {provider: good, model: good-1}
tenants:
  - {id: acme, api_keys: [sk-acme]}
  - {id: tiny, api_keys: [sk-tiny], requests_per_minute: 2, allowed_models: [fast]}
  - {id: capped, api_keys: [sk-capped], monthly_budget_usd: 5}
`))
	if err != nil {
		t.Fatal(err)
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	h := &harness{sink: &usage.MemorySink{}, flaky: provider.NewMock("flaky", 0, 0), good: provider.NewMock("good", 0, 0)}
	h.usage = usage.NewEmitter(h.sink, 100, log)
	s := New(Deps{
		Config:  cfg,
		Router:  router.New(cfg, map[string]provider.Provider{"flaky": h.flaky, "good": h.good}, nil),
		Auth:    auth.NewStore(cfg.Tenants),
		Limiter: ratelimit.NewMemory(),
		Cache:   cache.NewMemory(100),
		Budget:  budget.NewMemory(),
		Usage:   h.usage,
		Metrics: metrics.New(),
		Log:     log,
	})
	h.srv = httptest.NewServer(AccessLog(log, s))
	t.Cleanup(h.srv.Close)
	return h
}

func (h *harness) events() []usage.Event {
	h.usage.Close()
	return h.sink.Snapshot()
}

func (h *harness) post(t *testing.T, key, body string, hdr ...string) *http.Response {
	t.Helper()
	req, _ := http.NewRequest("POST", h.srv.URL+"/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+key)
	for i := 0; i+1 < len(hdr); i += 2 {
		req.Header.Set(hdr[i], hdr[i+1])
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

const chatBody = `{"model":"fast","messages":[{"role":"user","content":"hello"}]}`

func TestAuth(t *testing.T) {
	h := newHarness(t)
	if r := h.post(t, "wrong", chatBody); r.StatusCode != 401 {
		t.Fatalf("status %d", r.StatusCode)
	}
}

func TestChatAndUsageEvent(t *testing.T) {
	h := newHarness(t)
	r := h.post(t, "sk-acme", chatBody, "X-Request-ID", "req-123")
	if r.StatusCode != 200 {
		b, _ := io.ReadAll(r.Body)
		t.Fatalf("status %d: %s", r.StatusCode, b)
	}
	var resp types.ChatResponse
	json.NewDecoder(r.Body).Decode(&resp)
	if resp.Choices[0].Message.Content != "echo: hello" {
		t.Fatalf("content %q", resp.Choices[0].Message.Content)
	}
	if r.Header.Get("X-Gateway-Provider") != "good" || r.Header.Get("X-Request-ID") != "req-123" {
		t.Fatalf("headers %v", r.Header)
	}
	evs := h.events()
	if len(evs) != 1 {
		t.Fatalf("%d usage events", len(evs))
	}
	ev := evs[0]
	if ev.RequestID != "req-123" || ev.Tenant != "acme" || ev.Provider != "good" || ev.PromptTokens == 0 || ev.CostUSD <= 0 {
		t.Fatalf("bad event %+v", ev)
	}
}

func TestStreaming(t *testing.T) {
	h := newHarness(t)
	r := h.post(t, "sk-acme", `{"model":"fast","stream":true,"messages":[{"role":"user","content":"one two three"}]}`)
	if r.StatusCode != 200 || !strings.HasPrefix(r.Header.Get("Content-Type"), "text/event-stream") {
		t.Fatalf("status %d ct %s", r.StatusCode, r.Header.Get("Content-Type"))
	}
	var text string
	sawDone := false
	sc := bufio.NewScanner(r.Body)
	for sc.Scan() {
		line, ok := strings.CutPrefix(sc.Text(), "data: ")
		if !ok {
			continue
		}
		if line == "[DONE]" {
			sawDone = true
			continue
		}
		var c types.StreamChunk
		if err := json.Unmarshal([]byte(line), &c); err != nil {
			t.Fatal(err)
		}
		for _, ch := range c.Choices {
			text += ch.Delta.Content
		}
	}
	if text != "echo: one two three" || !sawDone {
		t.Fatalf("text %q done=%v", text, sawDone)
	}
	if ev := h.events()[0]; !ev.Stream || ev.CompletionTokens == 0 || ev.TTFTMs < 0 {
		t.Fatalf("bad stream event %+v", ev)
	}
}

func TestCacheHitSkipsUpstream(t *testing.T) {
	h := newHarness(t)
	body := `{"model":"fast","temperature":0,"messages":[{"role":"user","content":"cache me"}]}`
	if r := h.post(t, "sk-acme", body); r.Header.Get("X-Cache") != "MISS" {
		t.Fatalf("first X-Cache=%q", r.Header.Get("X-Cache"))
	}
	r := h.post(t, "sk-acme", body)
	if r.Header.Get("X-Cache") != "HIT" {
		t.Fatalf("second X-Cache=%q", r.Header.Get("X-Cache"))
	}
	// Streaming request for the same prompt is served from cache too.
	sb := strings.Replace(body, `"temperature"`, `"stream":true,"temperature"`, 1)
	rs := h.post(t, "sk-acme", sb)
	all, _ := io.ReadAll(rs.Body)
	if rs.Header.Get("X-Cache") != "HIT" || !strings.Contains(string(all), "echo: cache me") {
		t.Fatalf("stream cache: %q %s", rs.Header.Get("X-Cache"), all)
	}
	if h.good.Calls() != 1 {
		t.Fatalf("upstream called %d times, want 1", h.good.Calls())
	}
	// Other tenants never see acme's cached entries.
	if r := h.post(t, "sk-tiny", body); r.Header.Get("X-Cache") != "MISS" {
		t.Fatal("cache leaked across tenants")
	}
}

func TestFallbackHeader(t *testing.T) {
	h := newHarness(t)
	h.flaky.FailNext.Store(1)
	r := h.post(t, "sk-acme", strings.Replace(chatBody, "fast", "resilient", 1))
	if r.StatusCode != 200 || r.Header.Get("X-Gateway-Attempts") != "2" || r.Header.Get("X-Gateway-Provider") != "good" {
		t.Fatalf("status %d headers %v", r.StatusCode, r.Header)
	}
}

func TestRateLimitAndModelACL(t *testing.T) {
	h := newHarness(t)
	if r := h.post(t, "sk-tiny", strings.Replace(chatBody, "fast", "resilient", 1)); r.StatusCode != 403 {
		t.Fatalf("ACL: status %d", r.StatusCode)
	}
	h.post(t, "sk-tiny", chatBody)
	h.post(t, "sk-tiny", chatBody)
	r := h.post(t, "sk-tiny", chatBody)
	if r.StatusCode != 429 || r.Header.Get("Retry-After") == "" {
		t.Fatalf("3rd request with rpm=2: status %d", r.StatusCode)
	}
}

func TestBadRequests(t *testing.T) {
	h := newHarness(t)
	cases := map[string]int{
		`{not json`:                      400,
		`{"model":"fast","messages":[]}`: 400,
		`{"model":"nope","messages":[{"role":"user","content":"x"}]}`: 404,
	}
	for body, want := range cases {
		if r := h.post(t, "sk-acme", body); r.StatusCode != want {
			t.Errorf("%s: status %d want %d", body, r.StatusCode, want)
		}
	}
}

func TestAllUpstreamsDown(t *testing.T) {
	h := newHarness(t)
	h.flaky.FailNext.Store(100)
	h.good.FailNext.Store(100)
	r := h.post(t, "sk-acme", strings.Replace(chatBody, "fast", "resilient", 1))
	if r.StatusCode != 502 {
		t.Fatalf("status %d", r.StatusCode)
	}
	time.Sleep(10 * time.Millisecond)
	if ev := h.events()[0]; ev.Status != 502 || ev.Attempts != 2 {
		t.Fatalf("event %+v", ev)
	}
}

// fast costs $1 per prompt token in this config, so one call blows a $5 cap.
func TestMonthlyBudget(t *testing.T) {
	h := newHarness(t)
	if r := h.post(t, "sk-capped", chatBody); r.StatusCode != 200 {
		t.Fatalf("first call status %d", r.StatusCode)
	}
	r := h.post(t, "sk-capped", chatBody)
	body, _ := io.ReadAll(r.Body)
	if r.StatusCode != 429 || !strings.Contains(string(body), "insufficient_quota") {
		t.Fatalf("over budget: status %d %s", r.StatusCode, body)
	}
	if r := h.post(t, "sk-acme", chatBody); r.StatusCode != 200 {
		t.Fatal("other tenants affected by one tenant's budget")
	}
}
