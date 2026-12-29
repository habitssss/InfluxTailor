#!/usr/bin/env bash
# Isolated InfluxDB 2 round trip: create, snapshot, transform, load, query.
set -euo pipefail
cd "$(dirname "$0")/.."
work=$(mktemp -d)
id=''
cleanup() {
  if [[ -n "$id" ]]; then docker rm -fv "$id" >/dev/null || true; fi
  rm -rf "$work"
}
trap cleanup EXIT
it=${IT_BINARY:-$work/it}
if [[ -z ${IT_BINARY:-} ]]; then go build -o "$it" .; fi
image=${INFLUX_IMAGE:-influxdb:2.7-alpine}

secret=$(openssl rand -hex 32)
export IT_AUTH="Token $secret" IT_TOKEN="$secret"
args=(-e INFLUXD_ENGINE_PATH=/tmp/engine -e INFLUXD_BOLT_PATH=/tmp/influxd.bolt
      -e INFLUXD_STORAGE_CACHE_SNAPSHOT_WRITE_COLD_DURATION=2s
      -e INFLUXD_STORAGE_CACHE_SNAPSHOT_MEMORY_SIZE=1)
if [[ "$image" == quay.io/* ]]; then args+=(--platform linux/amd64); fi
server=influxd
if [[ -n "${INFLUXD_BINARY:-}" ]]; then
  args+=(--platform linux/arm64)
  server=/tmp/test-influxd
  args+=(-v "$INFLUXD_BINARY:$server:ro")
fi
id=$(docker run -d --rm -p 127.0.0.1::8086 "${args[@]}" --entrypoint "$server" "$image")
url="http://$(docker port "$id" 8086)"
api() { curl --max-time 15 -fsS -H "Authorization: $IT_AUTH" "$@"; }
for _ in {1..90}; do
  if api "$url/health" >/dev/null 2>&1 && api "$url/api/v2/setup" >/dev/null 2>&1; then break; fi
  sleep 1
done
version=$(docker exec "$id" "$server" version)
echo "$version"
if [[ -n "${EXPECTED_COMMIT:-}" && "$version" != *"git: $EXPECTED_COMMIT"* ]]; then
  echo "Build mismatch: expected $EXPECTED_COMMIT" >&2
  exit 1
fi
if [[ -n "${EXPECTED_VERSION:-}" && "$(echo "$version" | awk '{print $2}' | sed 's/^v//;s/+.*//')" != "$EXPECTED_VERSION" ]]; then
  echo "Image mismatch: expected $EXPECTED_VERSION" >&2
  exit 1
fi
api -H 'Content-Type: application/json' -d '{"username":"tester","password":"'"$(openssl rand -hex 12)"'","org":"lab","bucket":"src","token":"'"$secret"'"}' "$url/api/v2/setup" > "$work/setup.json"
bucket=$(python3 -c 'import sys,json; print(json.load(sys.stdin)["bucket"]["id"])' < "$work/setup.json")
org=$(python3 -c 'import sys,json; print(json.load(sys.stdin)["org"]["id"])' < "$work/setup.json")
for name in dst online; do
  api -H 'Content-Type: application/json' -d '{"orgID":"'"$org"'","name":"'"$name"'","retentionRules":[]}' "$url/api/v2/buckets" >/dev/null
done
api "$url/api/v2/write?org=lab&bucket=src&precision=ns" --data-binary @examples/sample.lp
dir="/tmp/engine/data/$bucket"
for _ in {1..40}; do
  if docker exec "$id" find "$dir" -name '*.tsm' 2>/dev/null | grep -q tsm; then break; fi
  sleep 1
done
docker cp "$id:$dir" "$work/tsm"
# Exercise the typed block exporter without a transform. The right endpoint
# excludes room B by one nanosecond, and the power series is filtered out.
cat > "$work/window.yml" <<YAML
data_path: '$work/tsm'
output_path: '$work/window.lp'
measurements: [weather]
start: 2024-03-09T16:00:00.000000001Z
end: 2024-03-09T16:00:00.000000002Z
YAML
"$it" --config "$work/window.yml"
head -n 1 examples/sample.lp | diff -u - "$work/window.lp"
echo 'PASS: TSM measurement and nanosecond window'
for target in dst online; do
echo "Testing $target"
if [[ "$target" == dst ]]; then
  echo "data_path: '$work/tsm'" > "$work/send.yml"
else
  cat > "$work/send.yml" <<YAML
influxdb2_source: {url: '$url', org: lab, bucket: src, token_env: IT_TOKEN}
start: 2024-03-09T00:00:00Z
end: 2024-03-11T00:00:00Z
YAML
fi
cat >> "$work/send.yml" <<YAML
influxdb2_target: {url: '$url', org: lab, bucket: '$target', token_env: IT_TOKEN}
batch_size: 2
compress: true
script: examples/clean.js
add_tags: {region: Shanghai}
YAML
"$it" --config "$work/send.yml"
api "$url/api/v2/query?org=lab" -H 'Content-Type: application/vnd.flux' -d 'from(bucket:"'"$target"'") |> range(start: 2024-03-09T00:00:00Z, stop: 2024-03-11T00:00:00Z)' > "$work/result.csv"
python3 - "$work/result.csv" <<'PY'
import csv,sys
rows=[]
with open(sys.argv[1]) as f:
    for r in csv.reader(f):
        if not r or r[0].startswith('#'): continue
        if '_field' in r: header=r; continue
        d=dict(zip(header,r))
        rows.append(tuple(d[k] for k in ('_measurement','_field','_value','_time','region','room')))
t='2024-03-09T16:00:00.00000000'
expected=[('power',k,v,t+'3Z','Shanghai','A') for k,v in [('count','9007199254740993'),('active','true'),('label','a b')]]
expected.append(('weather','temp_f','74.3',t+'1Z','Shanghai','A'))
if sorted(rows)!=sorted(expected): raise SystemExit('Unexpected rows: '+repr(rows))
print('PASS: InfluxDB 2 -> JS -> gzip HTTP -> Flux: 4 values checked')
PY
done
