#!/usr/bin/env bash
# Proves zero-downtime rollouts: a client pod inside the cluster calls the
# gateway Service continuously while the Deployment restarts, then fails if any
# request did not return 200.
#   ./scripts/rollout-check.sh <release-fullname> <api-key>
set -euo pipefail
NAME=${1:?fullname}
KEY=${2:?api key}

kubectl run rollout-client --image=curlimages/curl:8.11.1 --restart=Never --command -- sh -c "
  ok=0; bad=0; end=\$((\$(date +%s)+60))
  while [ \$(date +%s) -lt \$end ]; do
    code=\$(curl -s -o /dev/null -w '%{http_code}' -m 10 http://$NAME/v1/chat/completions \
      -H 'Authorization: Bearer $KEY' \
      -d '{\"model\":\"fast\",\"stream\":true,\"messages\":[{\"role\":\"user\",\"content\":\"rollout\"}]}')
    if [ \"\$code\" = 200 ]; then ok=\$((ok+1)); else bad=\$((bad+1)); echo \"non-200: \$code\"; fi
  done
  echo \"RESULT ok=\$ok failed=\$bad\""
kubectl wait --for=jsonpath='{.status.phase}'=Running pod/rollout-client --timeout=60s
sleep 5
kubectl rollout restart "deploy/$NAME"
kubectl rollout status "deploy/$NAME" --timeout=3m
kubectl wait --for=jsonpath='{.status.phase}'=Succeeded pod/rollout-client --timeout=120s
result=$(kubectl logs rollout-client | tail -1)
echo "$result"
kubectl delete pod rollout-client --wait=false >/dev/null
[[ $result == *"failed=0"* && $result != *"ok=0 "* ]]
