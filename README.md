# LLM Gateway

[![ci](https://github.com/jatin4114/llm-gateway/actions/workflows/ci.yml/badge.svg)](https://github.com/jatin4114/llm-gateway/actions/workflows/ci.yml)
[![release](https://github.com/jatin4114/llm-gateway/actions/workflows/release.yml/badge.svg)](https://github.com/jatin4114/llm-gateway/actions/workflows/release.yml)

A self-hosted, OpenAI-compatible gateway in Go that sits in front of many LLM providers (OpenAI, Anthropic, Ollama/vLLM, any OpenAI-compatible API) and adds what production AI traffic needs: **routing with fallback, circuit breaking, per-tenant rate limits, token and USD budgets, response caching, streaming, cost accounting, tracing and metrics**. It ships with a Helm chart and a CI/CD pipeline that tests it in a real Kubernetes cluster.

Point any OpenAI SDK at it by changing the base URL. Nothing else in the client changes.

```python
client = OpenAI(base_url="https://llm.yourdomain.com/v1", api_key="sk-...")
client.chat.completions.create(model="smart", messages=[...], stream=True)
```

## Architecture

```mermaid
flowchart LR
    C[Clients / OpenAI SDKs] --> IN[Ingress / LB<br/>TLS, SSE-safe]
    IN --> G1[gateway pod 1]
    IN --> G2[gateway pod N<br/>HPA]
    subgraph gateway [stateless gateway]
      direction TB
      A[auth → tenant] --> RL[rate limit<br/>RPM + TPM]
      RL --> BU[monthly USD budget]
      BU --> CA[response cache]
      CA --> R[router<br/>fallback / latency]
      R --> CB[circuit breaker +<br/>attempt timeout]
    end
    G1 & G2 -.- gateway
    CB --> P1[Anthropic]
    CB --> P2[OpenAI]
    CB --> P3[Ollama / vLLM]
    G1 & G2 <--> RD[(Redis<br/>buckets · cache · spend)]
    G1 & G2 -- usage events --> XS[(Redis Stream)]
    XS --> UW[usage-worker ×N<br/>consumer group]
    UW --> AGG[(per-tenant daily rollups)]
    G1 & G2 -- :9091/metrics --> PR[Prometheus] --> GF[Grafana]
    G1 & G2 -- OTLP --> OT[OpenTelemetry collector]
```

| Service | Role |
|---|---|
| `cmd/gateway` | Stateless HTTP API (`:8080`) plus an internal admin port (`:9091`). Scale horizontally; shared state lives in Redis. |
| `cmd/usage-worker` | Consumes usage events, rolls up tokens/cost/errors per tenant per day, serves `GET /v1/usage`. |
| `cmd/loadgen` | Closed-loop load generator reporting RPS, p50/p95/p99 latency and TTFT. |

Both binaries ship in one distroless, non-root, multi-arch image.

## Features and design decisions

**Routing and resilience**
- Model **aliases** (`smart`, `fast`) map to ordered targets. Clients never hard-code a vendor. `provider/model` addresses one upstream directly.
- `fallback` strategy tries targets in order; `latency` strategy orders by EWMA latency.
- Only **retriable** failures (429, 5xx, 529 overloaded, timeouts, network) fall back. A 400 is returned at once, since another provider won't fix a bad request.
- **Streaming fallback**: the router reads the first chunk before committing. If the upstream dies before producing it, the next target is tried and the client never notices. After bytes are sent, errors are reported in-band.
- **Circuit breaker** per `(provider, model)`: opens after N consecutive failures, skips the target during cooldown, then lets exactly one half-open probe through. Breakers are shared across aliases.
- **Per-attempt timeouts**: a hung provider is cut off after `attempt_timeout` (the whole response, or time to first token for streams) and the next target is tried. A client's own deadline never triggers fallback and never counts against a breaker.

**Multi-tenancy and limits**
- API keys map to tenants (looked up by SHA-256 digest). Per-tenant model allow-lists.
- **Token buckets** for requests/min and tokens/min, in memory or in **Redis via an atomic Lua script** using Redis's clock, so N replicas enforce one shared limit.
- TPM can't be checked exactly up front (output length is unknown), so the gateway takes an *estimate* before the call and settles the *actual* usage after. The bucket can go into debt, which throttles that tenant's next requests.
- **Monthly USD budgets** per tenant (`monthly_budget_usd`): month-to-date spend is tracked in Redis, and requests over the cap get OpenAI-style `insufficient_quota`.
- If Redis is down, rate limits and budgets **fail open**. Briefly losing limits is better than a full outage.

**Caching**
- Exact-match response cache for deterministic requests (`temperature: 0`, or `X-Cache: force`). Keys are **scoped per tenant**. Streaming requests are served from cache too (replayed as SSE), and completed streams are written to the cache.

**Usage and cost pipeline (event-driven)**
- Each request emits one usage event (tokens, cost, latency, TTFT, provider, attempts, cache hit) into a **bounded non-blocking queue**. A slow sink drops and counts events instead of adding latency.
- Events are batched into a **Redis Stream**. `usage-worker` replicas share it through a **consumer group**, reclaim stuck messages from dead workers (`XAUTOCLAIM`), and dedupe redeliveries with `SET NX` on `request_id`. The pipeline is at-least-once, but each event is counted exactly once.

**Operations**
- **OpenTelemetry tracing** (OTLP/HTTP, enabled by `OTEL_EXPORTER_OTLP_ENDPOINT`): a server span per request and a client span per upstream attempt (with `gen_ai.*` attributes). `traceparent` is propagated to providers.
- A separate **admin port** serves `/metrics` and `/admin/*`, so they are never exposed through the public ingress.
- Prometheus metrics: request rate/latency, **time-to-first-token**, upstream outcomes, fallbacks, breaker state, tokens and **USD spend per tenant**, cache hit ratio, rate-limit and budget rejections, dropped usage events, build info, and consumer-group lag for the worker. A Grafana dashboard is included.
- `X-Request-ID` propagation, structured JSON logs, `/healthz` and `/readyz`. On shutdown, readiness turns false first (`drain_delay`), in-flight streams drain, then usage events and spans are flushed.
- Pooled HTTP transport with HTTP/2. No client-wide timeouts (they would cut long streams); deadlines travel on the request context.

## Demo: running on Oracle Kubernetes Engine

Deployed in December 2026 to an OKE Basic cluster with two Arm nodes (2 OCPU / 12 GB each), behind ingress-nginx with a Let's Encrypt certificate.

![Grafana dashboard during a three-minute load test on OKE](docs/evidence/grafana-load.png)

A three-minute load test from inside the cluster, against **mock upstreams** (so spend is simulated):

| Traffic | Requests | Throughput | p50 | p95 | p99 | Non-200 |
|---|---|---|---|---|---|---|
| Streaming, first upstream failing 30% of calls (40 clients) | 91,884 | 510 req/s | 66 ms | 156 ms | 263 ms | 0 |
| Non-streaming, repeated prompt, so cache-heavy (20 clients) | 228,618 | 1,270 req/s | 12 ms | 41 ms | 70 ms | 0 |

- The HPA scaled the gateway from 2 to 6 pods under load.
- A rolling restart under light traffic completed with 62 of 62 requests succeeding.
- Raw output: [deployment evidence](docs/evidence/oke-2026-12-04.md).

**What load testing found:** with the bundled Redis limited to 256 Mi, a longer run OOM-killed it, because the usage stream and dedupe keys grow with request volume. Gateways then failed readiness and the public endpoint returned 503 until the release was rolled back. The run above used a 1 Gi limit. Bounding that memory is open work.

## Benchmarks

Measured on a single Windows laptop, with the gateway, mock upstreams (fixed 20 ms latency) and the load generator all on the same machine, 200 concurrent clients for 15 s:

| Scenario | Throughput | p50 | p95 | p99 | Success |
|---|---|---|---|---|---|
| Non-streaming, healthy upstream | **9.7k req/s** | 20.4 ms | 21.1 ms | 21.9 ms | 100% |
| Streaming, primary upstream failing **30%** of calls | **11.7k req/s** | 11.1 ms | 31.9 ms | 34.0 ms | **100%** (52k fallbacks) |

Upstream latency is a fixed 20 ms, so the gateway adds about **1–2 ms at p99**. Under a 30% upstream failure rate, clients saw zero errors.

Reproduce: `make run`, then `go run ./cmd/loadgen -c 200 -d 15s [-stream -model resilient]`.

## Quick start

**Zero dependencies** (mock providers, in-memory state):

```bash
go run ./cmd/gateway -config config.dev.yaml

curl localhost:8080/v1/chat/completions -H "Authorization: Bearer sk-dev-acme" \
  -d '{"model":"resilient","stream":true,"messages":[{"role":"user","content":"hi"}]}'

./scripts/smoke.sh http://localhost:8080 sk-dev-acme
```

To use a local model, uncomment the `ollama` provider in `config.dev.yaml` and call `model: "ollama/llama3.2"`.

**Kubernetes** (Helm chart: HPA, PDB, probes, hardened pod security, bundled or managed Redis, ingress with SSE settings, ServiceMonitor, NetworkPolicy, `helm test`):

```bash
helm upgrade --install llm-gateway deploy/helm/llm-gateway -n llm-gateway --create-namespace \
  --set secrets.DEMO_API_KEY=sk-demo --set image.tag=main
helm test llm-gateway -n llm-gateway
```

Going live with TLS, managed Redis and continuous deployment: **[docs/DEPLOY.md](docs/DEPLOY.md)**.

**Docker Compose** (nginx + 2 gateway replicas + Redis + usage-worker + Prometheus + Grafana):

```bash
cp .env.example .env
docker compose up --build
# gateway  http://localhost:8080   grafana http://localhost:3000   prometheus http://localhost:9090
# usage    curl -H "Authorization: Bearer change-me" "localhost:8090/v1/usage?tenant=acme"
```

## API

| Endpoint | |
|---|---|
| `POST /v1/chat/completions` | OpenAI-compatible, streaming and non-streaming |
| `GET /v1/models` | Aliases the tenant may use |
| `GET /healthz`, `/readyz` | Liveness / readiness |
| `:9091 GET /metrics` | Prometheus (admin port) |
| `:9091 GET /admin/targets` | Circuit breaker state per upstream (admin token) |

Response headers: `X-Request-ID`, `X-Gateway-Provider`, `X-Gateway-Upstream-Model`, `X-Gateway-Attempts`, `X-Cache: HIT|MISS`. Request header `X-Cache: skip|force` controls caching.

## CI/CD

| Workflow | What it does |
|---|---|
| `ci` | gofmt, vet, `go test -race` with coverage; `helm lint` + kubeconform; **Compose e2e** (nginx → 2 gateways → Redis → usage-worker, smoke test + usage API check); **Kubernetes e2e** in kind (helm install, `helm test`, smoke test, rolling restart under load) |
| `release` | Multi-arch (amd64/arm64) image to GHCR with SBOM and provenance; Helm chart to GHCR OCI on version tags |
| `deploy` | `helm upgrade --atomic` to your cluster after each release on `main` (environment-gated, auto-rollback) |

## Layout

```
cmd/gateway         HTTP server wiring, admin port, graceful drain
cmd/usage-worker    stream consumer + usage API + metrics
cmd/loadgen         load generator
internal/provider   OpenAI-compatible, Anthropic and mock adapters, SSE parsing
internal/router     aliases, strategies, fallback, circuit breaker, attempt timeouts, spans
internal/ratelimit  token bucket (memory + Redis Lua)
internal/budget     month-to-date spend tracking
internal/cache      LRU+TTL and Redis response cache
internal/usage      async emitter, Redis Stream sink, idempotent aggregator
internal/server     handlers, streaming, limits, budgets, metrics, usage events
internal/telemetry  OpenTelemetry setup
deploy/helm         Helm chart + production values example
deploy/             nginx, Prometheus, Grafana provisioning + dashboard
scripts/smoke.sh    end-to-end smoke test used by CI and after deploys
```

## Testing

`go test ./...` covers:
- fallback, breaker and attempt-timeout logic, including streaming fallback, and checks that client cancellations never trip breakers
- the Anthropic↔OpenAI translation, including SSE events
- memory and Redis limiter parity (miniredis) and budget tracking
- LRU/TTL caching
- idempotent usage aggregation through a real consumer group
- end-to-end HTTP tests: auth, ACLs, 429s, budgets, cache hits across stream modes, tenant cache isolation

CI also runs the full stack in Docker Compose and in a kind Kubernetes cluster.

## Roadmap

- **Semantic cache**: embed prompts, serve near-duplicates from a vector index (Qdrant / pgvector) above a similarity threshold.
- **Kafka + ClickHouse** usage pipeline for long-term analytics. The sink is behind an interface.
- HPA on in-flight requests (custom metrics), and hedged requests for tail latency.
- Tool/function-calling and multimodal content passthrough.

## License

MIT
