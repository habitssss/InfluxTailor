#!/usr/bin/env bash
# Synthetic LP only. No disk corpus, database connection or cloud resources.
set -euo pipefail
cd "$(dirname "$0")/.."
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
streams=${STREAMS:-1}
rows=${ROWS:-900000000}
[[ $streams =~ ^[1-4]$ && $rows =~ ^[1-9][0-9]{0,9}$ ]] || exit 2
go build -o "$work/gen" ./cmd/lpgen
go build -o "$work/it" .
printf 'data_path: "-"\noutput_path: unused.lp\n' >"$work/job.yml"
export GOMAXPROCS=2
pids=()
start=$SECONDS
for ((i=0;i<streams;i++)); do
  (nice -n 15 "$work/gen" -rows "$rows" -series 1000000 -start-ms "$((1710000000000+i*10000))" |
   nice -n 15 "$work/it" --config "$work/job.yml" --dry-run) 2>"$work/$i.log" &
  pids+=("$!")
done
status=0
for pid in "${pids[@]}"; do wait "$pid" || status=1; done
for log in "$work"/*.log; do
  cat "$log"
  grep -q "read=$rows filtered=0 prepared=$rows " "$log" || status=1
done
echo "streams=$streams elapsed_seconds=$((SECONDS-start))"
exit "$status"
