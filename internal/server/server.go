// Package server is the gateway's HTTP layer: an OpenAI-compatible API in
// front of the router, with auth, rate limiting, caching, metrics and usage events.
package server

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"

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

type Deps struct {
	Config  *config.Config
	Router  *router.Router
	Auth    *auth.Store
	Limiter ratelimit.Limiter
	Cache   cache.Cache // nil disables caching
	Budget  budget.Tracker
	Usage   *usage.Emitter
	Metrics *metrics.Metrics
	Log     *slog.Logger
	Ready   func(context.Context) error // dependency check for /readyz
}

type Server struct {
	Deps
	mux *http.ServeMux
}

func New(d Deps) *Server {
	s := &Server{Deps: d, mux: http.NewServeMux()}
	s.mux.HandleFunc("POST /v1/chat/completions", s.handleChat)
	s.mux.HandleFunc("GET /v1/models", s.handleModels)
	s.mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok")) })
	s.mux.HandleFunc("GET /readyz", s.handleReady)
	return s
}

// AdminHandler serves /metrics and /admin/* for the internal admin port. If an
// admin token is configured it is required for /admin/* (Prometheus scrapes
// /metrics from inside the cluster without one).
func (s *Server) AdminHandler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(s.Metrics.Registry, promhttp.HandlerOpts{}))
	mux.HandleFunc("GET /admin/targets", s.requireAdmin(s.handleTargets))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok")) })
	return mux
}

func (s *Server) requireAdmin(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		tok := s.Config.Server.AdminToken
		if tok != "" && subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+tok)) != 1 {
			writeError(w, http.StatusUnauthorized, "unauthorized", "admin token required")
			return
		}
		next(w, r)
	}
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	defer func() {
		if p := recover(); p != nil {
			s.Log.Error("panic", "panic", p, "path", r.URL.Path)
			writeError(w, http.StatusInternalServerError, "internal_error", "internal server error")
		}
	}()
	s.mux.ServeHTTP(w, r)
}

func newRequestID() string {
	b := make([]byte, 12)
	_, _ = rand.Read(b)
	return "req_" + hex.EncodeToString(b)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, code, msg string) {
	writeJSON(w, status, types.ErrorBody{Error: types.ErrorDetail{Message: msg, Type: code, Code: code}})
}

func (s *Server) handleReady(w http.ResponseWriter, r *http.Request) {
	if s.Ready != nil {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := s.Ready(ctx); err != nil {
			http.Error(w, "not ready: "+err.Error(), http.StatusServiceUnavailable)
			return
		}
	}
	w.Write([]byte("ready"))
}

func (s *Server) handleModels(w http.ResponseWriter, r *http.Request) {
	tenant, ok := s.Auth.Authenticate(r)
	if !ok {
		writeError(w, http.StatusUnauthorized, "invalid_api_key", "missing or invalid API key")
		return
	}
	list := types.ModelList{Object: "list", Data: []types.Model{}}
	for _, m := range s.Router.Models() {
		if tenant.CanUse(m) {
			list.Data = append(list.Data, types.Model{ID: m, Object: "model", OwnedBy: "gateway"})
		}
	}
	writeJSON(w, http.StatusOK, list)
}

type targetStatus struct {
	Target  string `json:"target"`
	Breaker string `json:"breaker"`
}

func (s *Server) handleTargets(w http.ResponseWriter, r *http.Request) {
	var out []targetStatus
	for _, t := range s.Router.Targets() {
		out = append(out, targetStatus{Target: t.Key(), Breaker: t.Breaker.State().String()})
	}
	writeJSON(w, http.StatusOK, out)
}

// estimateTokens is a cheap ~4 chars/token heuristic used only for the
// pre-flight TPM check; the real count from the upstream settles the bill.
func estimateTokens(req *types.ChatRequest) int {
	n := 0
	for _, m := range req.Messages {
		n += len(m.Content)/4 + 4
	}
	return n
}

// requestState carries everything the handler learns, so the deferred
// finisher can emit exactly one usage event regardless of the exit path.
type requestState struct {
	start    time.Time
	id       string
	tenant   *auth.Tenant
	req      *types.ChatRequest
	estimate int
	status   int
	errMsg   string
	result   router.Result
	usage    types.Usage
	cacheHit bool
	ttft     time.Duration
}

func (s *Server) handleChat(w http.ResponseWriter, r *http.Request) {
	st := &requestState{start: time.Now(), id: r.Header.Get("X-Request-ID")}
	if st.id == "" {
		st.id = newRequestID()
	}
	w.Header().Set("X-Request-ID", st.id)
	s.Metrics.InFlight.Inc()
	defer s.Metrics.InFlight.Dec()

	tenant, ok := s.Auth.Authenticate(r)
	if !ok {
		writeError(w, http.StatusUnauthorized, "invalid_api_key", "missing or invalid API key")
		return
	}
	st.tenant = tenant

	var req types.ChatRequest
	r.Body = http.MaxBytesReader(w, r.Body, s.Config.Server.MaxBodyBytes)
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", "invalid JSON body: "+err.Error())
		return
	}
	if req.Model == "" || len(req.Messages) == 0 {
		writeError(w, http.StatusBadRequest, "invalid_request", "model and messages are required")
		return
	}
	st.req = &req
	if !tenant.CanUse(req.Model) {
		writeError(w, http.StatusForbidden, "model_not_allowed", fmt.Sprintf("tenant may not use model %q", req.Model))
		return
	}
	route, err := s.Router.Resolve(req.Model)
	if err != nil {
		writeError(w, http.StatusNotFound, "model_not_found", err.Error())
		return
	}

	// From here on every outcome is metered and emitted.
	defer s.finish(st)

	if !s.checkLimits(w, r.Context(), st) || !s.checkBudget(w, r.Context(), st) {
		return
	}

	cacheable, cacheKey := s.cacheable(r, tenant.ID, &req)
	if cacheable {
		if s.serveFromCache(w, r.Context(), st, cacheKey) {
			return
		}
		w.Header().Set("X-Cache", "MISS")
	}

	ctx, cancel := context.WithTimeout(r.Context(), s.Config.Server.UpstreamTimeout)
	defer cancel()
	if req.Stream {
		s.streamChat(ctx, w, st, route, cacheable, cacheKey)
	} else {
		s.chat(ctx, w, st, route, cacheable, cacheKey)
	}
}

// checkLimits applies requests/min then tokens/min. If Redis is unreachable
// the gateway fails open: losing rate limiting briefly beats a full outage.
func (s *Server) checkLimits(w http.ResponseWriter, ctx context.Context, st *requestState) bool {
	t := st.tenant
	check := func(kind string, perMinute, cost int) bool {
		d, err := s.Limiter.Take(ctx, t.ID+":"+kind, perMinute, cost)
		if err != nil {
			s.Log.Warn("rate limiter unavailable; failing open", "err", err)
			return true
		}
		if !d.Allowed {
			s.Metrics.RateLimited.WithLabelValues(t.ID, kind).Inc()
			secs := int(d.RetryAfter.Seconds()) + 1
			w.Header().Set("Retry-After", strconv.Itoa(secs))
			st.status = http.StatusTooManyRequests
			st.errMsg = kind + " limit exceeded"
			writeError(w, http.StatusTooManyRequests, "rate_limit_exceeded",
				fmt.Sprintf("%s limit exceeded; retry after %ds", kind, secs))
			return false
		}
		return true
	}
	if !check("rpm", t.RequestsPerMinute, 1) {
		return false
	}
	st.estimate = estimateTokens(st.req)
	if !check("tpm", t.TokensPerMinute, st.estimate) {
		st.estimate = 0 // nothing was taken
		return false
	}
	return true
}

// checkBudget enforces the tenant's monthly USD cap (fails open on errors).
func (s *Server) checkBudget(w http.ResponseWriter, ctx context.Context, st *requestState) bool {
	limit := st.tenant.MonthlyBudgetUSD
	if limit <= 0 || s.Budget == nil {
		return true
	}
	spent, err := s.Budget.Spent(ctx, st.tenant.ID)
	if err != nil {
		s.Log.Warn("budget tracker unavailable; failing open", "err", err)
		return true
	}
	if spent < limit {
		return true
	}
	s.Metrics.RateLimited.WithLabelValues(st.tenant.ID, "budget").Inc()
	st.status, st.errMsg = http.StatusTooManyRequests, "monthly budget exhausted"
	writeError(w, http.StatusTooManyRequests, "insufficient_quota",
		fmt.Sprintf("monthly budget of $%.2f exhausted ($%.2f spent)", limit, spent))
	return false
}

func (s *Server) cacheable(r *http.Request, tenant string, req *types.ChatRequest) (bool, string) {
	if s.Cache == nil {
		return false, ""
	}
	switch r.Header.Get("X-Cache") {
	case "skip":
		return false, ""
	case "force":
	default:
		if req.Temperature == nil || *req.Temperature != 0 {
			return false, ""
		}
	}
	return true, cache.Key(tenant, req)
}

func (s *Server) serveFromCache(w http.ResponseWriter, ctx context.Context, st *requestState, key string) bool {
	raw, hit, err := s.Cache.Get(ctx, key)
	if err != nil {
		s.Log.Warn("cache get failed", "err", err)
	}
	var resp types.ChatResponse
	if !hit || json.Unmarshal(raw, &resp) != nil {
		s.Metrics.CacheLookups.WithLabelValues("miss").Inc()
		return false
	}
	s.Metrics.CacheLookups.WithLabelValues("hit").Inc()
	st.cacheHit, st.status, st.usage = true, http.StatusOK, resp.Usage
	resp.ID = st.id
	w.Header().Set("X-Cache", "HIT")
	if st.req.Stream {
		writeCachedStream(w, &resp)
	} else {
		writeJSON(w, http.StatusOK, resp)
	}
	return true
}

func (s *Server) storeCache(key string, resp *types.ChatResponse) {
	b, err := json.Marshal(resp)
	if err != nil {
		return
	}
	// Detached context: the client may already be gone, the write is still useful.
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := s.Cache.Set(ctx, key, b, s.Config.Cache.TTL); err != nil {
		s.Log.Warn("cache set failed", "err", err)
	}
}

func setRouteHeaders(w http.ResponseWriter, res router.Result) {
	if res.Target != nil {
		w.Header().Set("X-Gateway-Provider", res.Target.Provider.Name())
		w.Header().Set("X-Gateway-Upstream-Model", res.Target.Model)
	}
	w.Header().Set("X-Gateway-Attempts", strconv.Itoa(res.Attempts))
}

// upstreamError maps a routing failure to the status the client sees.
func upstreamError(err error) (int, string) {
	var pe *provider.Error
	switch {
	case errors.Is(err, router.ErrNoHealthyTargets):
		return http.StatusServiceUnavailable, "no_healthy_upstream"
	case errors.Is(err, context.DeadlineExceeded):
		return http.StatusGatewayTimeout, "upstream_timeout"
	case errors.Is(err, context.Canceled):
		return 499, "client_closed_request"
	case errors.As(err, &pe) && !pe.Retriable && (pe.StatusCode == 400 || pe.StatusCode == 404 || pe.StatusCode == 422):
		return http.StatusBadRequest, "upstream_rejected_request"
	default:
		return http.StatusBadGateway, "upstream_error"
	}
}

func (s *Server) chat(ctx context.Context, w http.ResponseWriter, st *requestState, route *router.Route, cacheable bool, key string) {
	resp, res, err := s.Router.Chat(ctx, route, st.req)
	st.result = res
	setRouteHeaders(w, res)
	if err != nil {
		status, code := upstreamError(err)
		st.status, st.errMsg = status, err.Error()
		writeError(w, status, code, err.Error())
		return
	}
	st.status, st.usage = http.StatusOK, resp.Usage
	writeJSON(w, http.StatusOK, resp)
	if cacheable && len(resp.Choices) > 0 && resp.Choices[0].FinishReason == "stop" {
		s.storeCache(key, resp)
	}
}

// finish settles token budgets, records metrics and emits the usage event.
func (s *Server) finish(st *requestState) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	alias := st.req.Model
	actual := st.usage.PromptTokens + st.usage.CompletionTokens
	if st.cacheHit {
		actual = 0 // served without touching an upstream
	}
	if st.estimate > 0 || actual > 0 {
		if err := s.Limiter.Adjust(ctx, st.tenant.ID+":tpm", st.tenant.TokensPerMinute, actual-st.estimate); err != nil {
			s.Log.Warn("tpm adjust failed", "err", err)
		}
	}

	ev := usage.Event{
		RequestID: st.id, Tenant: st.tenant.ID, Model: alias,
		LatencyMs: time.Since(st.start).Milliseconds(), TTFTMs: st.ttft.Milliseconds(),
		Attempts: st.result.Attempts, Stream: st.req.Stream, CacheHit: st.cacheHit,
		Status: st.status, Error: st.errMsg, Timestamp: st.start.UTC(),
	}
	if t := st.result.Target; t != nil && !st.cacheHit {
		ev.Provider, ev.UpstreamModel = t.Provider.Name(), t.Model
		ev.PromptTokens, ev.CompletionTokens = st.usage.PromptTokens, st.usage.CompletionTokens
		ev.CostUSD = t.Cost(st.usage)
		s.Metrics.Tokens.WithLabelValues(st.tenant.ID, alias, "prompt").Add(float64(ev.PromptTokens))
		s.Metrics.Tokens.WithLabelValues(st.tenant.ID, alias, "completion").Add(float64(ev.CompletionTokens))
		s.Metrics.Cost.WithLabelValues(st.tenant.ID, alias).Add(ev.CostUSD)
		if s.Budget != nil && ev.CostUSD > 0 {
			if err := s.Budget.Add(ctx, st.tenant.ID, ev.CostUSD); err != nil {
				s.Log.Warn("budget add failed", "err", err)
			}
		}
		if st.result.Attempts > 1 && st.status == http.StatusOK {
			s.Metrics.Fallbacks.WithLabelValues(alias).Inc()
		}
	}
	s.Metrics.Requests.WithLabelValues(alias, strconv.Itoa(st.status)).Inc()
	s.Metrics.RequestDuration.WithLabelValues(alias, strconv.FormatBool(st.req.Stream)).Observe(time.Since(st.start).Seconds())
	if st.ttft > 0 {
		s.Metrics.TTFT.WithLabelValues(alias).Observe(st.ttft.Seconds())
	}
	s.Usage.Emit(ev)
}
