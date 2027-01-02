# InfluxTailor

**English** | [简体中文](README.zh-CN.md)

InfluxTailor is a Go command-line tool for filtering, transforming, and moving time-series data in batches. Read from a live InfluxDB OSS 2.x bucket, a TSM snapshot, or a Line Protocol (LP) file. Write LP or Parquet files, load databases including ClickHouse and TimescaleDB, or send metrics via Prometheus Remote Write.

The binary runs JavaScript and WebAssembly transforms without Node.js or a local `libflux` installation. File-to-file jobs need no database server. InfluxTailor moves data points, not users, permissions, tasks, dashboards, or retention policies. It is not a continuous replication service or a substitute for a database backup.

## Quick start

Use Go 1.27.5 or later. If you use GVM, run `gvm use go1.27.5` first. From the repository root:

```sh
make build  # or: go build -trimpath -o bin/influxtailor .
./bin/influxtailor --config examples/demo.yml --dry-run
./bin/influxtailor --config examples/demo.yml
diff -u examples/expected.lp demo.lp
```

The [demo job](examples/demo.yml) reads three lines from [sample.lp](examples/sample.lp). It adds a `region` tag, then [clean.js](examples/clean.js) drops an outlier and converts 23.5°C to 74.3°F. The output should match [expected.lp](examples/expected.lp) exactly. InfluxTailor refuses to overwrite an existing file by default, so choose a new output path before running the demo again.

`--dry-run` reads the source, runs transforms, and validates the resulting lines. It does not create an output file or contact the write endpoint, so it cannot verify write permissions or destination availability. A live source still receives a query, and all configured token variables must be set.

## Transfer data between InfluxDB 2.x buckets

Edit [examples/influxdb2.yml](examples/influxdb2.yml) with the source and destination `url`, `org`, and `bucket`. Use base URLs without `/api/v2`. The buckets can be on different servers. Create the destination bucket first and use HTTPS for remote connections.

Set `INFLUX_READ_TOKEN` and `INFLUX_WRITE_TOKEN` securely in your environment. Grant read access to the source bucket and write access to the destination bucket respectively. Each `token_env` names a variable containing a **raw token**. InfluxTailor adds the `Token ` prefix.

```sh
./bin/influxtailor --config examples/influxdb2.yml --dry-run
./bin/influxtailor --config examples/influxdb2.yml
```

- `influxdb2_source` queries `/api/v2/query` with Flux `from` and `range` and streams annotated CSV one row at a time. It requires `start` and `end`. Each query has a 30-minute timeout including transfer time. Split large jobs into smaller time windows. No access to the server's filesystem is required, so the summary reports `files=0`.
- `influxdb2_target` posts batches to `/api/v2/write` with nanosecond precision. It supports `compress` and `batch_size`. InfluxTailor rejects identical source and destination URLs, organizations, and buckets. Check aliases and reverse proxies yourself to avoid writing back to the source.
- To import an offline snapshot, replace `influxdb2_source` with `data_path`. To export a live bucket to a file, replace `influxdb2_target` with `output_path`.

### Version coverage

The [compatibility matrix](scripts/influxdb2-versions.tsv) lists 39 InfluxDB OSS builds, their Git commits, and the images or archives used to reproduce the tests. Each build was tested with both online and offline inputs and a destination running the same version. See the [validation report](docs/influxdb2-validation.md) (in Chinese).

| Series | Tested releases |
| --- | --- |
| 2.0–2.4 | 2.0.0–2.0.9, 2.1.0–2.1.1, 2.2.0, 2.3.0, 2.4.0 |
| 2.5–2.7 | 2.5.0–2.5.1, 2.6.0–2.6.1, 2.7.0–2.7.12 |
| 2.8–2.10 | 2.8.0, 2.9.0–2.9.1, 2.10.0–2.10.3 |

The official 2.3.0 image reports `2.3.0+SNAPSHOT.090f681737`; its commit matches the `v2.3.0` tag. The matrix does not cover every cross-version pairing, InfluxDB Cloud, prereleases, or future releases.

## Configure a job

Without `--config`, InfluxTailor reads `config.yml`, which ships with placeholder paths. Run `go run ./scripts job.yml` to generate a new template. Paths are relative to the **current working directory**, not the YAML file. Each configuration must contain exactly one YAML document. Unknown keys are rejected.

```yaml
data_path: /snapshots/one-bucket
output_path: weather.lp.gz
compress: true
overwrite: false
measurements: [weather]
start: 2024-03-09T00:00:00Z
end: 2024-03-11T00:00:00Z
add_tags: {region: Shanghai}
script: examples/clean.js
```

Choose exactly one source (`data_path`, `data_paths`, or `influxdb2_source`) and one destination (`output_path`, `http_url`, `destination`, or `influxdb2_target`).

The pipeline matches measurement names exactly, filters by time, merges tags, runs the optional script, validates each line, and writes the result. `start` is inclusive and `end` is exclusive. Use RFC 3339 timestamps in UTC. Omitted filters impose no restriction. `add_tags` replaces existing values for matching keys.

### Files and snapshots

- **Input:** Supply a single `.tsm` file, a directory to scan recursively for `.tsm` files, or one `.lp` or `.lp.gz` file. The scanner does not follow symlinks. LP input requires one point per line with an explicit nanosecond timestamp. Blank lines and `#` comments are ignored.
- **Snapshot consistency:** Use a **consistent, read-only snapshot of one bucket** and keep its tombstone files. The pure Go TSM1 reader from InfluxDB 1.8.10 verifies each block's CRC, decodes it, and applies tombstone deletion ranges. It does not read the WAL, unflushed cache, metadata, or InfluxDB 3 Parquet files. It does not merge or deduplicate across files. Do not point one job at a directory containing multiple buckets.
- **What a script receives:** TSM and Flux deliver one field value per point. Fields with the same timestamp are not automatically combined. LP input preserves all fields on a line. For example, the three sample lines become five field values when read back from the database. Scripts should check whether a field exists before using it.
- **Output:** Each line may occupy up to 8 MiB including the newline. `compress` defaults to `false`; use `.lp.gz` for gzip output. Keep output outside the database directory. InfluxTailor writes a temporary file in the destination directory and publishes it only after success. By default, this requires hard-link support to prevent overwrites. With `overwrite: true`, a rename replaces the destination. A read or script failure leaves the previous file intact.

## Export to SQL, IoTDB, Prometheus or Parquet

For a local columnar file, use the following job (no database required):

```yaml
data_path: examples/sample.lp
output_path: export.parquet
compress: true
```

The `.parquet` suffix selects Parquet; compression is internal Zstd. [ClickHouse](examples/targets/clickhouse.yml), [TimescaleDB](examples/targets/timescaledb.yml) and Parquet store one row per field with exact Unix nanoseconds and typed nullable values. Prepare the SQL tables first. [IoTDB](examples/targets/iotdb.yml) uses REST v2 and [Prometheus](examples/targets/prometheus.yml) uses Remote Write v1. Both assume millisecond timestamps and reject unaligned values by default. See [schemas, setup and readback tests](docs/formats.md). These adapters are outputs only. `make formats` runs isolated integration tests.

## Import an LP export into another database

Set `output_path: export.lp` in the export job. Then run a second job against a prepared database, for example:

```yaml
data_path: export.lp
destination:
  type: greptimedb
  url: http://127.0.0.1:4000
  database: public
batch_size: 5000
```

[Presets](examples/targets/) cover InfluxDB 1.x, InfluxDB 3 Core, QuestDB, VictoriaMetrics, GreptimeDB, TDengine and CnosDB. Use a base URL and, when needed, `destination.authorization_env` for the complete header value. Run `--dry-run` first. [Tested versions and limits](docs/targets.md) include QuestDB's µs and VictoriaMetrics' ms resolution, numeric-only VictoriaMetrics fields and multi-field row semantics. `make targets` runs isolated write/readback tests.

### Scaling a job

- `data_path: "-"` reads uncompressed LP on stdin. Alternatively set `data_paths: [/disk1/snapshot, /disk2/part.lp.gz]` and `read_workers: 2`. Paths are processed in listed order, directories in lexical walk order. Overlap and hard links to the same input are rejected. Workers read ahead LP/gzip or warm TSM file prefixes and tails, not entire TSM files. Keep snapshots immutable.
- `write_workers: 4` allows four concurrent HTTP batches. Both worker settings default to serial (0 or 1) and are capped at 8. **Concurrent HTTP batches can arrive out of order.** A failure cancels pending work, but in-flight batches may already be stored. Use one writer for conflicting points. See [measurements and reproduction](docs/scaling.md).

## Recover a large database import

[Recovery example](examples/recover.yml) · [Semantics and fault tests](docs/recovery.md). Set `checkpoint_path: import-progress.json` for immutable LP, LP.gz or TSM inputs without scripts. Run the same command again after inspecting a failure. `max_retries: 3` and `adaptive: true` optionally retry transient failures and adjust batch size and concurrency. A failed window may be replayed: **only use with duplicate-tolerant destinations**. `--runtime-stats` reports heap, GC and HTTP connection reuse.

## Write to an HTTP endpoint

Use `http_url` instead of `output_path` or `influxdb2_target`. For example:

```yaml
data_path: examples/sample.lp
http_url: https://influx.example.org/api/v2/write?org=lab&bucket=target&precision=ns
authorization_env: INFLUX_AUTH
batch_size: 5000
compress: true
```

Unlike `token_env`, `authorization_env` names a variable containing the **complete Authorization header value**, such as `Token <token>`. Keep credentials out of URLs and source control. Use plain HTTP only for local testing. For other endpoints, check the write URL, field type support, timestamp precision, and gzip support.

Each batch is limited to `batch_size` lines (default 5,000) and 8 MiB of uncompressed data. Requests time out after 30 seconds. The client does not follow redirects and counts only 2xx responses as accepted.

**By default writes stop on the first failure.** There are no transactions across batches. Previously accepted batches are not rolled back. After a timeout or partial write, inspect the destination before rerunning the job.

### Read the job summary

Exit code `0` means the job completed. The summary goes to standard error. Protect logs because parse errors can include input data.

| Counter | Meaning |
| --- | --- |
| `files` | Input files processed in full |
| `read` | Points that entered the pipeline |
| `filtered` | Points dropped by filters or the script |
| `prepared` | Points that passed validation, not necessarily written |
| `http_accepted` | LP lines in acknowledged HTTP batches |
| `copy_accepted` | LP lines in successful TimescaleDB COPY batches |

## Custom transforms

Set `script` to one `.js` or `.wasm` file, or omit it to skip scripting. A job reuses one runtime and processes points sequentially. Calls have a one-second timeout, but the runtime does not provide complete resource isolation. **Run only trusted scripts.**

### JavaScript

The embedded goja runtime calls a synchronous `transform(p)` function. Return a point to keep it or `null` to drop it. Node.js APIs are not available. See [examples/clean.js](examples/clean.js).

```js
function transform(p) {
    if (p.fields.temp !== undefined && p.fields.temp > 100) return null;
    p.tags.region = "Shanghai";
    return p;
}
```

`p.measurement` is a string, `p.tags` maps strings to strings, `p.fields` holds typed field values, and `p.timestamp` is a nanosecond `BigInt`. Use `BigInt` for integers, for example `p.fields.count += 1n`. An existing unsigned field retains `uint64` under its original name. Other `BigInt` values become `int64`. JavaScript `Number` values become floats. Strings and booleans retain their types.

### WebAssembly

The wazero runtime provides no WASI or host imports and limits linear memory to 64 MiB. The module must export `memory`, `alloc(i32 length) -> i32 offset`, and `transform(i32 offset, i32 length) -> i64`.

Input is one LP line without a trailing newline. Return `0` to drop it. Otherwise, pack the output offset into the high 32 bits and the length into the low 32 bits. The module manages and reuses its own buffers.

Set `script: examples/wasm/filter.wasm` to keep only the `weather` measurement. To rebuild the [C example](examples/wasm/filter.c):

```sh
zig cc -target wasm32-freestanding -Os -nostdlib -Wl,--no-entry -Wl,--export-memory -Wl,--strip-all examples/wasm/filter.c -o examples/wasm/filter.wasm
```

## Development and testing

- `make test` runs `go vet` and tests with race detection. Coverage includes TSM encoding and decoding, tombstones, corrupted blocks, data types, gzip, JavaScript, WebAssembly, HTTP failures, and file protection.
- `make integration` requires Docker, Bash, curl, OpenSSL, and Python 3. It starts an isolated `influxdb:2.7-alpine` container on a random loopback port. It tests both TSM and live queries, transforms sample data, writes compressed batches to separate buckets, and compares the results with Flux. The script removes the container and temporary files on exit.
- `make matrix` checks all 39 server versions and verifies their reported versions and Git commits. Run `VERSION=2.0.0 make matrix` for a single version. The full matrix requires network access, disk space, and Docker support for Linux amd64 and arm64. Early releases use Quay. Versions 2.7.2, 2.10.0, and 2.10.2 use InfluxData archives with pinned SHA-256 checksums. Other versions use Docker Hub.
- `make bench` covers full and selective LP/TSM exports, tag updates, tombstones, scripts, gzip, loopback HTTP, and Flux CSV decoding. See [measurements and reproduction steps](docs/performance.md), including the memory trade-off of ordered parallel TSM export. The HTTP benchmark does not measure database ingestion.
