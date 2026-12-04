# Running it on Oracle Cloud for free (OKE Basic + Ampere A1)

This is the Oracle-specific version of [DEPLOY.md](DEPLOY.md). The result:

- a **Basic** OKE cluster, whose control plane is free
- 2 × `VM.Standard.A1.Flex` nodes (2 OCPU / 12 GB each), which is exactly the Always Free Ampere allowance
- one 10 Mbps flexible load balancer, also free
- managed Redis outside the cluster (Upstash).

Commands are PowerShell. `oci` is the OCI CLI; if you installed it in a venv, call it as
`& "$env:USERPROFILE\oci-cli-venv\Scripts\oci.exe"`.

## 0. Account notes

- Always Free resources exist **only in your home region**, and the home region can't be changed.
- The console's *Quick create* always makes an **Enhanced** cluster. That type is billed, and you can't
  downgrade it to Basic later. Use the script below instead.
- On a free-tier account, A1 nodes often fail with "Out of host capacity" (in the audit log it shows as
  `LaunchInstance` 500 InternalError). Upgrading to **Pay-As-You-Go** usually fixes this. Always Free usage stays free.
- Add a cost alert before anything else (see [Cost alerts](#cost-alerts)).

## 1. Sign in the CLI

```powershell
oci session authenticate --region ap-hyderabad-1 --profile-name DEFAULT
```

This browser session lasts about 1 hour. `oci session refresh --profile DEFAULT` extends it, up to about 24 hours.

## 2. Network, cluster and node pool

```powershell
$env:OCI_CLI_AUTH = "security_token"; bash scripts/oke-create-basic.sh
```

The script is safe to re-run, because it reuses anything that already exists. It creates:

- VCN `oke-<name>-vcn` with an internet gateway
- public subnets for the API endpoint, the nodes and load balancers
- a `BASIC_CLUSTER` on the newest Kubernetes version
- node pool `pool1`.

It exits with code 2 if the nodes didn't come up, and prints the command to retry.

## 3. kubeconfig (for your laptop)

```powershell
oci ce cluster create-kubeconfig --cluster-id <CLUSTER_ID> --region ap-hyderabad-1 --token-version 2.0.0 --kube-endpoint PUBLIC_ENDPOINT --auth security_token --file "$env:USERPROFILE\.kube\config"
```
```powershell
kubectl get nodes
```

This kubeconfig expires along with the CLI session. CI uses its own credential (step 8).

## 4. Ingress controller on the free load balancer

```powershell
helm repo add ingress-nginx https://kubernetes.github.io/ingress-nginx
```
```powershell
helm upgrade --install ingress-nginx ingress-nginx/ingress-nginx -n ingress-nginx --create-namespace -f deploy/oci/ingress-nginx-values.yaml --wait
```
```powershell
kubectl -n ingress-nginx get svc ingress-nginx-controller
```

Wait until the service shows an `EXTERNAL-IP`.

## 5. DNS

At your DNS provider, add an **A record**: `llm.<your domain>` pointing to that `EXTERNAL-IP`.
On Cloudflare, use "DNS only" (grey cloud) until the certificate has been issued.

## 6. TLS with cert-manager

```powershell
helm repo add jetstack https://charts.jetstack.io
```
```powershell
helm upgrade --install cert-manager jetstack/cert-manager -n cert-manager --create-namespace --set crds.enabled=true --wait
```

Then create the `letsencrypt` ClusterIssuer (HTTP-01 through nginx):

```powershell
kubectl apply -f deploy/oci/cluster-issuer.yaml
```

## 7. Deploy the gateway

```powershell
Copy-Item deploy/helm/values.prod.example.yaml values.prod.yaml
```

`values.prod.yaml` is gitignored. Edit it:

- `ingress.host` is your hostname.
- `externalRedis.url` is your Upstash `rediss://` URL.
- Fill in `secrets` with real keys.
- **Two nodes:** use `gateway.autoscaling.minReplicas: 2` and `gateway.pdb.minAvailable: 1`.
- **No extra operators:** turn off `metrics.serviceMonitor` and `otel` unless you've installed
  the Prometheus Operator and an OTel collector.

```powershell
helm upgrade --install llm-gateway deploy/helm/llm-gateway -n llm-gateway --create-namespace -f values.prod.yaml --wait
```
```powershell
helm test llm-gateway -n llm-gateway --logs
```
```powershell
kubectl -n llm-gateway get certificate
```
```powershell
bash scripts/smoke.sh https://llm.<your domain> <tenant api key>
```

The image is multi-arch (amd64 + arm64), so it runs on the A1 nodes as-is.

## 8. Continuous deployment (GitHub secrets)

First create a namespaced deploy account with a token that doesn't expire:

```powershell
kubectl apply -f deploy/oci/deployer-rbac.yaml
```

Then build a kubeconfig from that token and store both secrets in the `production` environment:

```bash
# Git Bash
NS=llm-gateway
SERVER=https://$(oci ce cluster get --cluster-id <CLUSTER_ID> --auth security_token --query 'data.endpoints."public-endpoint"' --raw-output)
CA=$(kubectl -n $NS get secret deployer-token -o jsonpath='{.data.ca\.crt}')
TOKEN=$(kubectl -n $NS get secret deployer-token -o jsonpath='{.data.token}' | base64 -d)
cat > /tmp/deployer.kubeconfig <<EOF
apiVersion: v1
kind: Config
clusters: [{name: oke, cluster: {server: $SERVER, certificate-authority-data: $CA}}]
users: [{name: deployer, user: {token: $TOKEN}}]
contexts: [{name: deployer, context: {cluster: oke, user: deployer, namespace: $NS}}]
current-context: deployer
EOF
base64 -w0 /tmp/deployer.kubeconfig | gh secret set KUBECONFIG_B64 --env production
gh secret set GATEWAY_VALUES --env production < values.prod.yaml
rm /tmp/deployer.kubeconfig
```

After this, every successful `release` on `main` triggers `deploy`.

## Autoscaling and rollout check

OKE doesn't ship a metrics server, and without one the autoscaler shows CPU as `<unknown>` and never scales:

```powershell
helm repo add metrics-server https://kubernetes-sigs.github.io/metrics-server/
```
```powershell
helm upgrade --install metrics-server metrics-server/metrics-server -n kube-system --set resources.requests.cpu=50m --set resources.requests.memory=100Mi --wait
```

To check that a rolling restart drops no requests (Git Bash, with `llm-gateway` as the current namespace).
`PAUSE` keeps a rate-limited key under 120 requests a minute:

```bash
PAUSE=0.8 ./scripts/rollout-check.sh llm-gateway <tenant api key>
```

## Cost alerts

The script doesn't create these. They're one-time CLI commands, run in the home region against the root compartment (tenancy OCID):

```powershell
oci budgets budget budget create -c <TENANCY_OCID> --amount 1 --reset-period MONTHLY --target-type COMPARTMENT --targets '["<TENANCY_OCID>"]' --display-name free-tier-guard --auth security_token
```
```powershell
oci budgets budget alert-rule create --budget-id <BUDGET_ID> --type ACTUAL --threshold 1 --threshold-type PERCENTAGE --recipients you@example.com --display-name any-actual-spend --auth security_token
```
```powershell
oci budgets budget alert-rule create --budget-id <BUDGET_ID> --type FORECAST --threshold 100 --threshold-type PERCENTAGE --recipients you@example.com --display-name forecast-1usd --auth security_token
```

To see them in the console: **☰ menu → Billing & Cost Management → Cost Management → Budgets**, then open `free-tier-guard`.
For actual spend, see **Cost Analysis** on the same menu. Budgets are evaluated about every hour, so an alert can arrive a few hours after the spend starts.

## Pausing and cleanup

- **Pause the workers:** run `oci ce node-pool update --node-pool-id <POOL_ID> --size 0 --force`. The Basic control plane is free, so there's nothing else to pause.
- **Remove everything:**
  1. `helm uninstall` the releases, so the load balancer is deleted.
  2. Delete the cluster: `oci ce cluster delete`.
  3. Delete the subnets, security lists, route table, internet gateway and VCN, in that order.
