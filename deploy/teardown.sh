#!/bin/bash
# Delete the endpoint and its deployment (stops billing). The registered model, data and environment are kept.
# Usage: EP=epflights60303551 bash deploy/teardown.sh
: "${EP:?set EP first}"
if az ml online-endpoint show -n "$EP" >/dev/null 2>&1; then
  az ml online-endpoint delete -n "$EP" --yes --no-wait
  echo "delete requested; waiting until it is gone ..."
  for i in $(seq 1 40); do az ml online-endpoint show -n "$EP" >/dev/null 2>&1 || break; printf "."; sleep 15; done; echo
fi
LEFT=$(az ml online-endpoint list --query "[?name=='$EP'].name" -o tsv)
[ -z "$LEFT" ] && echo "$EP is gone. Registered models and data were not touched." || { echo "$EP still exists: run this again"; exit 1; }
