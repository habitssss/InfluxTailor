#!/usr/bin/env bash
# Run from the repository root. Requires Docker, curl, Go and python3.
set -euo pipefail
image=apache/iotdb:1.3.7-standalone
tmp=$(mktemp -d)
cid=
cleanup() {
  if [[ -n $cid ]]; then docker rm -fv "$cid" >/dev/null; fi
  rm -rf "$tmp"
}
trap cleanup EXIT
go build -mod=readonly -o "$tmp/it" .
cid=$(docker run -d -p 127.0.0.1::18080 -e enable_rest_service=true "$image")
base=http://$(docker port "$cid" 18080/tcp)
for i in {1..90}; do
  if curl -fs --max-time 2 "$base/ping" | grep -q '"code":200'; then break; fi
  sleep 1
done
curl -fsS --max-time 3 "$base/ping" | grep -q '"code":200'
sed "s|http://127.0.0.1:18080|$base|" examples/targets/iotdb.yml >"$tmp/job.yml"
cd "$tmp"
export IT_AUTH="Basic $(printf root:root | base64)"
cat >export.lp <<'LP'
m,k=A i=9007199254740993i,d=3.25,b=true,s="abc" 1710000000000000000
m,k=B i=-2i 1710000000001000000
LP
./it --config job.yml --dry-run
./it --config job.yml
curl -fsS -H "Authorization: $IT_AUTH" -H 'Content-Type: application/json' \
  -d '{"sql":"select ** from root.demo"}' "$base/rest/v2/query" > result.json
python3 - <<'PY'
import json
r = json.load(open('result.json'))
assert r['timestamps'] == [1710000000000, 1710000000001], r
actual = dict(zip(r['expressions'], zip(r['data_types'], r['values'])))
assert actual == {
    'root.demo.m_6d_t_6b_41.f_69': ('INT64', [9007199254740993, None]),
    'root.demo.m_6d_t_6b_41.f_64': ('DOUBLE', [3.25, None]),
    'root.demo.m_6d_t_6b_41.f_62': ('BOOLEAN', [True, None]),
    'root.demo.m_6d_t_6b_41.f_73': ('TEXT', ['abc', None]),
    'root.demo.m_6d_t_6b_42.f_69': ('INT64', [None, -2]),
}, r
PY
# Schema mismatch returns HTTP 200 with a non-success code in JSON.
echo 'm,k=A i="bad" 1710000000002000000' >export.lp
if ./it --config job.yml >err.log 2>&1 || ! grep -q 'code 507' err.log; then
  cat err.log >&2
  exit 1
fi
echo 'IoTDB smoke test passed'
