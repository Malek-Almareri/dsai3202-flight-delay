#!/bin/bash
# Wait for an Azure ML job to end and print its status. Usage: bash ml/wait_job.sh JOB_NAME
J="$1"
[ -z "$J" ] && { echo "usage: bash ml/wait_job.sh JOB_NAME"; exit 2; }
last=""
for i in $(seq 1 240); do
  s=$(az ml job show -n "$J" --query status -o tsv 2>/dev/null)
  if [ "$s" != "$last" ]; then printf "\n  %s " "$s"; last="$s"; else printf "."; fi
  case "$s" in
    Completed) echo; exit 0;;
    Failed|Canceled|NotResponding) echo; echo "  job ended as $s: see the studio, Outputs + logs, user_logs/std_log.txt"; exit 1;;
  esac
  sleep 15
done
echo; echo "  still running after 60 minutes: stop waiting and check the studio"; exit 3
