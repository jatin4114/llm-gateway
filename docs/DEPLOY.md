# Going live on Kubernetes

This takes you from an empty cluster to a public HTTPS endpoint with CI/CD. Any conformant cluster works: GKE, EKS, AKS, DigitalOcean, Civo, k3s on a VPS.

## 0. What you get

```
Internet ─▶ ingress-nginx (TLS via cert-manager) ─▶ Service :80 ─▶ gateway pods (HPA 3–30, PDB)
                                                                   │  admin :9091 (metrics, breakers) — cluster-internal only
                                                                   ├─▶ Redis (managed, rediss://) ◀─ usage-worker ×2
                                                                   └─▶ Anthropic / OpenAI / self-hosted models
```

## 1. Cluster add-ons (once per cluster)

```bash
helm repo add ingress-nginx https://kubernetes.github.io/ingress-nginx
helm repo add jetstack https://charts.jetstack.io
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
helm repo update

helm install ingress-nginx ingress-nginx/ingress-nginx -n ingress-nginx --create-namespace
helm install cert-manager jetstack/cert-manager -n cert-manager --create-namespace --set crds.enabled=true
# Optional: Prometheus Operator + Grafana (enables metrics.serviceMonitor.enabled=true)
helm install monitoring prometheus-community/kube-prometheus-stack -n monitoring --create-namespace
```

Create a Let's Encrypt issuer (replace the email):

```yaml
# cluster-issuer.yaml
apiVersion: cert-manager.io/v1
kind: ClusterIssuer
metadata: {name: letsencrypt}
spec:
  acme:
    server: https://acme-v02.api.letsencrypt.org/directory
    email: you@example.com
    privateKeySecretRef: {name: letsencrypt-account}
    solvers: [{http01: {ingress: {ingressClassName: nginx}}}]
```

```bash
kubectl apply -f cluster-issuer.yaml
```

Point a DNS A record (e.g. `llm.yourdomain.com`) at the ingress controller's external IP: `kubectl -n ingress-nginx get svc ingress-nginx-controller`.

## 2. Values

```bash
cp deploy/helm/values.prod.example.yaml values.prod.yaml   # gitignored; holds secrets
```

Fill in the provider keys, tenant keys (`openssl rand -hex 24`), admin token, Redis URL and host. For anything beyond a demo, keep secrets out of the values file. Create them with external-secrets or sealed-secrets and set `existingSecret`.

## 3. First deploy (by hand)

```bash
helm upgrade --install llm-gateway deploy/helm/llm-gateway \
  -n llm-gateway --create-namespace -f values.prod.yaml \
  --set image.tag=main --atomic --wait
helm test llm-gateway -n llm-gateway
./scripts/smoke.sh https://llm.yourdomain.com "$ACME_API_KEY" smart
```

## 4. Continuous deployment

The `deploy` workflow runs after every successful `release` on `main`. It deploys the exact `sha-<commit>` image with `--atomic`, so a failed rollout rolls back on its own.

1. Create a deploy ServiceAccount with rights only in the target namespace and export a kubeconfig for it ([guide](https://kubernetes.io/docs/reference/access-authn-authz/service-accounts-admin/)).
2. In the GitHub repo, go to **Settings → Environments → New environment `production`**. Add required reviewers if you want a manual approval gate.
3. Add environment secrets:
   - `KUBECONFIG_B64`: `base64 -w0 deploy-kubeconfig.yaml`
   - `GATEWAY_VALUES`: the contents of `values.prod.yaml`
4. Optional variable `K8S_NAMESPACE` (default `llm-gateway`).

Until `KUBECONFIG_B64` exists, the deploy job skips with a notice and doesn't fail.

**Releases:** `git tag v1.0.0 && git push --tags` publishes `ghcr.io/<owner>/llm-gateway:1.0.0` (amd64 and arm64, with SBOM and provenance) and the chart at `oci://ghcr.io/<owner>/charts/llm-gateway`. To roll back: `helm rollback llm-gateway -n llm-gateway`, or run **deploy** manually with an older tag.

> GHCR packages start private. Make the package public under GitHub → Packages → llm-gateway → Settings, or add an `imagePullSecrets` entry.

## 5. Operating it

| Question | Where to look |
|---|---|
| Is it up? | `kubectl -n llm-gateway get pods`, `helm test` |
| Latency / errors / TTFT / spend | Grafana: import `deploy/grafana/dashboards/gateway.json` |
| Which upstreams are failing? | `gateway_upstream_requests_total{outcome="error"}`, or `curl -H "Authorization: Bearer $ADMIN_TOKEN" localhost:9091/admin/targets` via port-forward |
| Tenant usage and cost | `GET /v1/usage?tenant=<id>` on the usage-worker service (admin token) |
| Usage pipeline lag | `usage_worker_pending_messages`, `gateway_usage_events_dropped_total` |
| One slow request | `X-Request-ID` header → logs; trace in your OTel backend |

**Suggested alerts**
- `sum(rate(gateway_requests_total{status=~"5.."}[5m])) / sum(rate(gateway_requests_total[5m])) > 0.02`
- `max(gateway_circuit_breaker_state) == 1` for 5m: an upstream is down.
- `histogram_quantile(0.95, sum by (le) (rate(gateway_time_to_first_token_seconds_bucket[5m]))) > 3`
- `increase(gateway_usage_events_dropped_total[10m]) > 0`

**Failure modes**
- *Redis down:* rate limits, budgets and the cache fail open. Traffic keeps flowing, `/readyz` reports not ready, and logs show `failing open`.
- *Provider outage:* breakers open and traffic moves to the next target. Check `gateway_fallbacks_total`.
- *Pod termination:* readiness turns false, then a `drain_delay` wait, then in-flight streams drain within `terminationGracePeriodSeconds`.
