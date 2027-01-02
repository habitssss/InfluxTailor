#!/usr/bin/env bash
# Round-trip final LP through a disposable Prometheus Remote Write receiver.
set -euo pipefail
cd "$(dirname "$0")/.."
work=$(mktemp -d)
id=''
image=prom/prometheus:v3.5.0
pulled=''
cleanup() {
  if [[ -n "$id" ]]; then docker rm -fv "$id" >/dev/null || true; fi
  rm -rf "$work"
  if [[ -n "$pulled" && $(docker image inspect -f '{{.Id}}' "$image" 2>/dev/null) == "$pulled" ]]; then
    docker image rm "$image" >/dev/null || true
  fi
}
trap cleanup EXIT
it=${IT_BINARY:-$work/it}
if [[ -z ${IT_BINARY:-} ]]; then go build -o "$it" .; fi
if ! docker image inspect "$image" >/dev/null 2>&1; then
  docker pull "$image"
  pulled=$(docker image inspect -f '{{.Id}}' "$image")
fi
id=$(docker run --rm -d -p 127.0.0.1::9090 "$image" \
  --config.file=/etc/prometheus/prometheus.yml --storage.tsdb.path=/prometheus --web.enable-remote-write-receiver)
url="http://$(docker port "$id" 9090/tcp)"
api() { curl --noproxy '*' --max-time 10 -fsS "$@"; }
for _ in {1..60}; do
  if api "$url/-/ready" >/dev/null 2>&1; then break; fi
  sleep 1
done
api "$url/-/ready" >/dev/null
base=$(($(date +%s)-5))
cat > "$work/points.lp" <<LP
probe,room=A,Zone=north temp=23.5,count=3i ${base}123000000
probe,Zone=north,room=A temp=-2.5,count=4i ${base}124000000
LP
sed -e "s@^  url: .*@  url: $url@" -e "s@^data_path: export.lp@data_path: $work/points.lp@" \
  examples/targets/prometheus.yml > "$work/job.yml"
grep -Fxq "  url: $url" "$work/job.yml"
NO_PROXY=127.0.0.1 "$it" --config "$work/job.yml"
api -G "$url/api/v1/query" --data-urlencode 'query={__name__=~"probe_(temp|count)"}[1m]' \
  --data-urlencode "time=$((base+1))" > "$work/result"
python3 - "$base" "$work/result" <<'PY'
import json, sys
base = int(sys.argv[1])
with open(sys.argv[2]) as f:
    rows = json.load(f)['data']['result']
expected = {"probe_temp": [23.5, -2.5], "probe_count": [3, 4]}
for row in rows:
    metric = row['metric']
    name = metric['__name__']
    samples = [(round(t*1000), float(v)) for t, v in row['values']]
    if metric != {'__name__': name, 'Zone': 'north', 'room': 'A'} or samples != list(zip(
            [base*1000+123, base*1000+124], expected.pop(name))):
        raise SystemExit(f'unexpected result: {row}')
if expected:
    raise SystemExit(f'missing metrics: {expected}')
print('Prometheus Remote Write OK:', rows)
PY
