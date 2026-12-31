#!/usr/bin/env bash
# Run against fresh databases only. No host files are mounted.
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
api() { curl --max-time 15 -fsS -H "Authorization: $IT_AUTH" "$@"; }
for target in tdengine cnosdb; do
  if [[ $target == tdengine ]]; then
    image=tdengine/tdengine:3.3.6.13
    port=6041
    login=root:taosdata
    sql=/rest/sql/demo
  else
    image=cnosdb/cnosdb:community-2.4.3.4
    port=8902
    login=root:
    sql=/api/v1/sql?db=public
  fi
  IT_AUTH="Basic $(printf %s "$login" | base64)"
  export IT_AUTH
  id=$(docker run --rm -d -p "127.0.0.1::$port" "$image")
  url="http://$(docker port "$id" "$port")"
  for _ in {1..90}; do
    if [[ $target == tdengine ]]; then
      if api "$url/rest/sql" -d "create database if not exists demo precision 'ns'" 2>/dev/null | grep -q '"code":0'; then break; fi
    elif api "$url$sql" -d 'select 1' >/dev/null 2>&1; then break; fi
    sleep 1
  done
  sed -e "s@^  url: .*@  url: $url@" -e "s@^data_path: export.lp@data_path: examples/sample.lp@" "examples/targets/$target.yml" > "$work/sample.yml"
  grep -Fxq "  url: $url" "$work/sample.yml"
  "$it" --config "$work/sample.yml"
  for compress in true false; do
    # Use adjacent nanoseconds in a single series to expose time truncation.
    sed -e "s/compress: true/compress: $compress/" \
        -e "s@examples/sample.lp@$work/points.lp@" "$work/sample.yml" > "$work/job.yml"
    if [[ $compress == true ]]; then
      echo 'probe,room=A temp=23.5 1710000000000000001'
    else
      echo 'probe,room=A temp=24.5 1710000000000000002'
    fi > "$work/points.lp"
    "$it" --config "$work/job.yml"
  done
  if [[ $target == tdengine ]]; then ts=_ts; else ts=time; fi
  api "$url$sql" -d "select $ts,room,temp from probe order by $ts" > "$work/result"
  python3 - "$target" "$work/result" <<'PY'
import csv, json, sys
with open(sys.argv[2]) as f:
    if sys.argv[1] == 'tdengine':
        result = json.load(f)
        if result['code'] != 0:
            raise SystemExit(result)
        rows = result['data']
    else:
        rows = list(csv.reader(f))[1:]
actual = [(ts.rstrip('Z'), room, float(temp)) for ts, room, temp in rows]
if actual != [('2024-03-09T16:00:00.000000001', 'A', 23.5), ('2024-03-09T16:00:00.000000002', 'A', 24.5)]:
    raise SystemExit(f'unexpected rows: {actual}')
print(sys.argv[1], 'OK:', actual)
PY
  docker rm -fv "$id" >/dev/null
  id=''
done
