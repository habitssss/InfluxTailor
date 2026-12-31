#!/usr/bin/env bash
# Create a real disposable InfluxDB shard, freeze it and check every exported field.
set -euo pipefail
cd "$(dirname "$0")/.."
work=$(mktemp -d); cid=''
cleanup(){ if [[ -n "$cid" ]]; then docker rm -fv "$cid" >/dev/null || true; fi; rm -rf "$work"; }
trap cleanup EXIT
rows=${ROWS:-10000000}
[[ $rows =~ ^[1-9][0-9]{4,8}$ ]] && (( rows%10000==0 && rows<=30000000 )) || exit 2
go build -o "$work/it" .
go build -o "$work/gen" ./cmd/lpgen
go build -o "$work/check" ./cmd/checkfixture
cid=$(docker run -d --memory=4g --cpus=3 -e INFLUXDB_DATA_CACHE_SNAPSHOT_WRITE_COLD_DURATION=2s -e INFLUXDB_REPORTING_DISABLED=true -p 127.0.0.1::8086 influxdb:1.8.10)
url="http://$(docker port "$cid" 8086)"
for i in {1..60}; do curl -fsS "$url/ping" 2>/dev/null && break; sleep 1; done
curl -fsS "$url/query" -d 'q=CREATE DATABASE fixture'
printf 'data_path: "-"\nwrite_workers: 4\ndestination: {type: influxdb1, url: "%s", database: fixture}\n' "$url" > "$work/load.yml"
"$work/gen" -rows "$rows" -series 10000 | "$work/it" --config "$work/load.yml"
# Wait for WAL snapshots, then shut down before copying; a missing point fails the test.
for i in {1..90}; do
 sleep 2
 if docker exec "$cid" sh -c 'test -z "$(find /var/lib/influxdb/wal/fixture -name "*.wal" -size +0c -print -quit)"'; then break; fi
done
docker stop -t 60 "$cid" >/dev/null
docker cp "$cid:/var/lib/influxdb/data/fixture" "$work/shard"
du -sk "$work/shard"
printf 'data_path: "%s/shard"\nread_workers: 2\noutput_path: "%s/export.lp"\n' "$work" "$work" > "$work/out.yml"
"$work/it" --config "$work/out.yml"
wc -c "$work/export.lp"
"$work/check" "$rows" < "$work/export.lp"
