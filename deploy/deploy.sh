#!/bin/bash
# Create (or update) the endpoint and its one deployment, then print the URL. Safe to run again: this is also the redeploy step.
# Usage: EP=epflights60303551 bash deploy/deploy.sh        (optional: MODEL_VERSION=1)
set -e
: "${EP:?set EP to your endpoint name first, for example: export EP=epflights60303551}"
MV="${MODEL_VERSION:-1}"
THR=$(az ml model show -n flight-delay-gbt -v "$MV" --query tags.val_threshold -o tsv)
[ -n "$THR" ] || { echo "model flight-delay-gbt:$MV has no val_threshold tag"; exit 1; }
echo "endpoint $EP | model flight-delay-gbt:$MV | decision threshold $THR (from the model's tag)"
sed "s/__EP__/$EP/" deploy/endpoint.yml > deploy/.endpoint-filled.yml
sed -e "s/__EP__/$EP/" -e "s/__THRESHOLD__/$THR/" -e "s/__MODEL_VERSION__/$MV/g" deploy/deployment.yml > deploy/.deployment-filled.yml
if az ml online-endpoint show -n "$EP" >/dev/null 2>&1; then echo "endpoint exists"; else
  echo "creating endpoint ..."; az ml online-endpoint create -f deploy/.endpoint-filled.yml --query "{name:name,state:provisioning_state,auth:auth_mode}" -o table; fi
START=$(date +%s)
if az ml online-deployment show -n candidate --endpoint-name "$EP" >/dev/null 2>&1; then
  echo "deployment exists: updating (about 5 minutes) ..."; az ml online-deployment update -f deploy/.deployment-filled.yml --query "{name:name,state:provisioning_state}" -o table
else
  echo "creating deployment (5 to 15 minutes; the first one builds the image) ..."
  az ml online-deployment create -f deploy/.deployment-filled.yml --query "{name:name,state:provisioning_state}" -o table
fi
az ml online-endpoint update -n "$EP" --traffic "candidate=100" --query "{name:name,traffic:traffic}" -o json
echo "deployment ready after $(( $(date +%s) - START )) s"
echo "URL: $(az ml online-endpoint show -n "$EP" --query scoring_uri -o tsv)"
az ml online-deployment get-logs -n candidate --endpoint-name "$EP" --lines 400 2>/dev/null | grep "INFO:score:init" | tail -1
