#!/usr/bin/env bash
# Create a free-tier OKE *Basic* cluster (the console's Quick create always makes
# an Enhanced, billed cluster). Builds a public VCN like Quick create's, then the
# cluster, then a 2-node VM.Standard.A1.Flex pool (2 OCPU / 12 GB each), which is
# exactly the Always Free Ampere allowance.
#
# Re-runnable: every resource is looked up by name first and reused if present.
#
# Auth: whatever the OCI CLI is configured for. For a browser login, first run
#   oci session authenticate --region ap-hyderabad-1 --profile-name DEFAULT
# and then: OCI_CLI_AUTH=security_token ./scripts/oke-create-basic.sh
#
# Env overrides: OCI_BIN, COMPARTMENT_ID (default: tenancy root), REGION,
# CLUSTER_NAME, K8S_VERSION (default: newest offered), NODE_COUNT, OCPUS, MEM_GB.
set -euo pipefail

OCI_BIN=${OCI_BIN:-oci}
REGION=${REGION:-ap-hyderabad-1}
CLUSTER_NAME=${CLUSTER_NAME:-llm_gateway}
NODE_COUNT=${NODE_COUNT:-2}
OCPUS=${OCPUS:-2}
MEM_GB=${MEM_GB:-12}
NAME=${CLUSTER_NAME//_/-}
P="oke-${NAME}"

oci() { "$OCI_BIN" --region "$REGION" "$@" | tr -d '\r'; }
log() { printf '==> %s\n' "$*" >&2; }

if [[ -z "${COMPARTMENT_ID:-}" ]]; then
  # Root compartment = tenancy OCID, read from the CLI config (first profile).
  COMPARTMENT_ID=$(grep -m1 '^tenancy' "${OCI_CLI_CONFIG_FILE:-$HOME/.oci/config}" | cut -d= -f2 | tr -d ' \r')
fi
[[ "$COMPARTMENT_ID" == ocid1.tenancy.* || "$COMPARTMENT_ID" == ocid1.compartment.* ]] \
  || { log "set COMPARTMENT_ID (could not read tenancy from OCI config)"; exit 1; }
C=$COMPARTMENT_ID
log "compartment: $C  region: $REGION"

# ---------- network ----------
VCN=$(oci network vcn list -c "$C" --display-name "${P}-vcn" --query 'data[0].id' --raw-output)
if [[ -z "$VCN" || "$VCN" == "null" ]]; then
  log "creating VCN"
  VCN=$(oci network vcn create -c "$C" --display-name "${P}-vcn" --cidr-blocks '["10.0.0.0/16"]' \
        --dns-label okevcn --wait-for-state AVAILABLE --query 'data.id' --raw-output)
fi
log "vcn: $VCN"

IGW=$(oci network internet-gateway list -c "$C" --vcn-id "$VCN" --display-name "${P}-igw" --query 'data[0].id' --raw-output)
if [[ -z "$IGW" || "$IGW" == "null" ]]; then
  log "creating internet gateway"
  IGW=$(oci network internet-gateway create -c "$C" --vcn-id "$VCN" --display-name "${P}-igw" \
        --is-enabled true --wait-for-state AVAILABLE --query 'data.id' --raw-output)
fi

RT=$(oci network route-table list -c "$C" --vcn-id "$VCN" --display-name "${P}-rt-public" --query 'data[0].id' --raw-output)
if [[ -z "$RT" || "$RT" == "null" ]]; then
  log "creating route table"
  RT=$(oci network route-table create -c "$C" --vcn-id "$VCN" --display-name "${P}-rt-public" \
       --route-rules "[{\"destination\":\"0.0.0.0/0\",\"destinationType\":\"CIDR_BLOCK\",\"networkEntityId\":\"$IGW\"}]" \
       --wait-for-state AVAILABLE --query 'data.id' --raw-output)
fi

EP_CIDR=10.0.0.0/28
NODE_CIDR=10.0.10.0/24
LB_CIDR=10.0.20.0/24
ALL_EGRESS='[{"destination":"0.0.0.0/0","protocol":"all","isStateless":false}]'
tcp() { # src min max
  printf '{"source":"%s","protocol":"6","isStateless":false,"tcpOptions":{"destinationPortRange":{"min":%s,"max":%s}}}' "$1" "$2" "$3"; }
icmp_frag() { printf '{"source":"%s","protocol":"1","isStateless":false,"icmpOptions":{"type":3,"code":4}}' "$1"; }

# API endpoint: kubectl from anywhere, kubelet/proxymux from nodes.
EP_IN="[$(tcp 0.0.0.0/0 6443 6443),$(tcp $NODE_CIDR 12250 12250),$(icmp_frag $NODE_CIDR)]"
# Workers: everything from nodes (pod overlay) and endpoint; NodePorts + kube-proxy health from LBs.
NODE_IN="[{\"source\":\"$NODE_CIDR\",\"protocol\":\"all\",\"isStateless\":false},{\"source\":\"$EP_CIDR\",\"protocol\":\"6\",\"isStateless\":false},$(tcp $LB_CIDR 30000 32767),$(tcp $LB_CIDR 10256 10256),$(icmp_frag 0.0.0.0/0)]"
# Load balancers: public HTTP/HTTPS.
LB_IN="[$(tcp 0.0.0.0/0 80 80),$(tcp 0.0.0.0/0 443 443)]"

seclist() { # name ingress-json
  local id
  id=$(oci network security-list list -c "$C" --vcn-id "$VCN" --display-name "$1" --query 'data[0].id' --raw-output)
  if [[ -z "$id" || "$id" == "null" ]]; then
    log "creating security list $1"
    id=$(oci network security-list create -c "$C" --vcn-id "$VCN" --display-name "$1" \
         --ingress-security-rules "$2" --egress-security-rules "$ALL_EGRESS" \
         --wait-for-state AVAILABLE --query 'data.id' --raw-output)
  fi
  echo "$id"
}
EP_SL=$(seclist "${P}-sl-endpoint" "$EP_IN")
NODE_SL=$(seclist "${P}-sl-nodes" "$NODE_IN")
LB_SL=$(seclist "${P}-sl-lb" "$LB_IN")

subnet() { # name cidr dns seclist
  local id
  id=$(oci network subnet list -c "$C" --vcn-id "$VCN" --display-name "$1" --query 'data[0].id' --raw-output)
  if [[ -z "$id" || "$id" == "null" ]]; then
    log "creating subnet $1 ($2)"
    id=$(oci network subnet create -c "$C" --vcn-id "$VCN" --display-name "$1" --cidr-block "$2" \
         --dns-label "$3" --route-table-id "$RT" --security-list-ids "[\"$4\"]" \
         --prohibit-public-ip-on-vnic false --wait-for-state AVAILABLE --query 'data.id' --raw-output)
  fi
  echo "$id"
}
EP_SUB=$(subnet "${P}-endpoint" $EP_CIDR kubeapi "$EP_SL")
NODE_SUB=$(subnet "${P}-nodes" $NODE_CIDR nodes "$NODE_SL")
LB_SUB=$(subnet "${P}-lb" $LB_CIDR lb "$LB_SL")

# ---------- cluster ----------
if [[ -z "${K8S_VERSION:-}" ]]; then
  K8S_VERSION=$(oci ce cluster-options get --cluster-option-id all \
                --query 'data."kubernetes-versions" | [-1]' --raw-output)
fi
log "kubernetes: $K8S_VERSION"

CLUSTER=$(oci ce cluster list -c "$C" --name "$CLUSTER_NAME" --lifecycle-state ACTIVE --lifecycle-state CREATING \
          --query 'data[0].id' --raw-output)
if [[ -z "$CLUSTER" || "$CLUSTER" == "null" ]]; then
  log "creating BASIC cluster $CLUSTER_NAME (takes ~7-10 min)"
  oci ce cluster create -c "$C" --name "$CLUSTER_NAME" --vcn-id "$VCN" --kubernetes-version "$K8S_VERSION" \
      --type BASIC_CLUSTER --endpoint-subnet-id "$EP_SUB" --endpoint-public-ip-enabled true \
      --service-lb-subnet-ids "[\"$LB_SUB\"]" --pods-cidr 10.244.0.0/16 --services-cidr 10.96.0.0/16 \
      --cluster-pod-network-options '[{"cniType":"FLANNEL_OVERLAY"}]' \
      --wait-for-state SUCCEEDED --wait-for-state FAILED --max-wait-seconds 1800 >/dev/null
  CLUSTER=$(oci ce cluster list -c "$C" --name "$CLUSTER_NAME" --lifecycle-state ACTIVE --query 'data[0].id' --raw-output)
fi
[[ -n "$CLUSTER" && "$CLUSTER" != "null" ]] || { log "cluster did not reach ACTIVE"; exit 1; }
log "cluster: $CLUSTER  type: $(oci ce cluster get --cluster-id "$CLUSTER" --query 'data.type' --raw-output)"

# ---------- node pool ----------
POOL=$(oci ce node-pool list -c "$C" --cluster-id "$CLUSTER" --name pool1 \
       --query 'data[?"lifecycle-state"!=`DELETED`] | [0].id' --raw-output)
if [[ -z "$POOL" || "$POOL" == "null" ]]; then
  V=${K8S_VERSION#v}
  IMAGE=$(oci ce node-pool-options get --node-pool-option-id "$CLUSTER" \
          --query "data.sources[?contains(\"source-name\", 'aarch64') && contains(\"source-name\", 'OKE-$V') && !contains(\"source-name\", 'GPU')] | [0].\"image-id\"" \
          --raw-output)
  [[ -n "$IMAGE" && "$IMAGE" != "null" ]] || { log "no aarch64 OKE $V image found"; exit 1; }
  ADS=$(oci iam availability-domain list -c "$C" --query 'data[].name' --raw-output | tr -d '[]" ' | tr ',' ' ')
  PLACEMENT=$(for ad in $ADS; do printf '{"availabilityDomain":"%s","subnetId":"%s"},' "$ad" "$NODE_SUB"; done)
  log "creating node pool: $NODE_COUNT x VM.Standard.A1.Flex ${OCPUS} OCPU / ${MEM_GB} GB"
  oci ce node-pool create -c "$C" --cluster-id "$CLUSTER" --name pool1 --kubernetes-version "$K8S_VERSION" \
      --node-shape VM.Standard.A1.Flex --node-shape-config "{\"ocpus\":$OCPUS,\"memoryInGBs\":$MEM_GB}" \
      --node-source-details "{\"sourceType\":\"IMAGE\",\"imageId\":\"$IMAGE\"}" \
      --placement-configs "[${PLACEMENT%,}]" --size "$NODE_COUNT" \
      --initial-node-labels "[{\"key\":\"name\",\"value\":\"$CLUSTER_NAME\"}]" \
      --wait-for-state SUCCEEDED --wait-for-state FAILED --max-wait-seconds 2400 >/dev/null || true
  POOL=$(oci ce node-pool list -c "$C" --cluster-id "$CLUSTER" --name pool1 --query 'data[0].id' --raw-output)
fi
log "node pool: $POOL"
oci ce node-pool get --node-pool-id "$POOL" \
  --query 'data.nodes[].{name:name,state:"lifecycle-state",ip:"public-ip",err:"node-error".message}' --output table || true
echo "CLUSTER_ID=$CLUSTER"
ACTIVE=$(oci ce node-pool get --node-pool-id "$POOL" \
         --query 'length(data.nodes[?"lifecycle-state"==`ACTIVE`])' --raw-output)
if [[ "${ACTIVE:-0}" -lt "$NODE_COUNT" ]]; then
  log "only ${ACTIVE:-0}/$NODE_COUNT nodes ACTIVE. If no instances were launched, A1 is most likely"
  log "out of host capacity (audit log shows LaunchInstance 500 InternalError). Retry later with:"
  log "  oci ce node-pool update --node-pool-id $POOL --size $NODE_COUNT --force"
  exit 2
fi
