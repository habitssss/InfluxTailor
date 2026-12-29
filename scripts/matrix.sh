#!/usr/bin/env bash
# Verify each actual server build; do not infer versions from mutable Docker tags.
set -euo pipefail
cd "$(dirname "$0")/.."
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
export IT_BINARY="$work/it"
go build -o "$IT_BINARY" .
archive() {
  local v=$1 sha
  case "$v" in
    2.7.2) sha=b9fa5d76f7c4aaaf2f000049274cd4b3e2fc96d0f30405477ecadc296c2ea83e ;;
    2.10.0) sha=0a3239b5ddac9a48580651911a2730b14c5db195c5965ac766cb44019c80499d ;;
    2.10.2) sha=f822f4f9683b671b38afaef37a1dd047b9293d4f1b1cdc1df7a0636fae9d771b ;;
    *) return 1 ;;
  esac
  curl -fsSL --retry 2 "https://dl.influxdata.com/influxdb/releases/influxdb2-${v}_linux_arm64.tar.gz" -o "$work/$v.tgz"
  python3 - "$work/$v" "$sha" <<'PY'
import hashlib, os, sys, tarfile, shutil
path,sha=sys.argv[1:]
with open(path+'.tgz','rb') as f:
    if hashlib.sha256(f.read()).hexdigest()!=sha: raise SystemExit('unexpected archive digest')
with tarfile.open(path+'.tgz') as tar,open(path,'wb') as f:
    m=next(m for m in tar if m.name.endswith('/influxd') and m.isfile())
    shutil.copyfileobj(tar.extractfile(m),f)
os.chmod(path,0o755)
PY
  export INFLUXD_BINARY="$work/$v" INFLUX_IMAGE=influxdb:2.7.11
}
count=0
while read -r v commit image; do
  if [[ -n "${VERSION:-}" && "$v" != "$VERSION" ]]; then continue; fi
  unset INFLUXD_BINARY
  export EXPECTED_VERSION="$v" EXPECTED_COMMIT="$commit" INFLUX_IMAGE="$image"
  if [[ "$image" == archive ]]; then archive "$v"; fi
  bash scripts/integration.sh </dev/null
  count=$((count+1))
done < scripts/influxdb2-versions.tsv
[[ $count -gt 0 ]] || { echo 'No matching version' >&2; exit 1; }
echo "PASS: $count InfluxDB builds, online and offline"
