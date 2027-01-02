# Importing exported Line Protocol

For a two-step migration, set `output_path: export.lp` in your original export job. Remove its previous write settings. Use a separate job for import, for example:

```yaml
data_path: export.lp
destination:
  type: influxdb3
  url: https://influx.example.org:8181
  database: telemetry
  authorization_env: IT_AUTH
batch_size: 5000
compress: true
```

Use the server base URL, including any reverse proxy prefix, **not** a write URL. Set `IT_AUTH` securely to the whole header value (e.g. `Bearer …`); omit the key for a local server without authentication. Never embed credentials in the URL. For native InfluxDB OSS 2.x use `influxdb2_target` and a raw `token_env` instead. Prepare the database, schema and permissions first. You can also replace `data_path` with a live source or snapshot and skip the intermediate file. A `.lp.gz` source is decompressed independently of `compress`, which controls the output only.

To try the file format without a database, start in the repository root with no existing `export.lp`. The following commands create a small synthetic export and validate a GreptimeDB import without sending it:

```sh
make build
( set -o noclobber; go run ./cmd/lpgen -rows 100 -series 10 > export.lp )
./bin/influxtailor --config examples/targets/greptimedb.yml --dry-run
```

For a real transfer, supply your own export instead. Check the destination and credentials in the selected example before removing `--dry-run`. Synthetic points default to March 2024 and may be outside your retention window.

For **ClickHouse, TimescaleDB, Apache IoTDB, Prometheus Remote Write and Parquet**, see [additional output formats](formats.md).

## Tested LP combinations

[Examples](../examples/targets/) are starting points for local servers. Plain and gzip HTTP requests were tested for each preset. The compatibility claims below are for the listed samples and builds, not every release or schema.

| Type | Build, default HTTP port | `database` | Verified behavior and constraints |
|---|---|---|---|
| `influxdb1` | 1.8.10, 8086 | required | `/write`; ns; signed integers, floats, booleans and strings. Preset rejects unsigned fields. |
| `influxdb3` | Core 3.12.4, 8181 | required | `/api/v3/write_lp`; ns, including unsigned fields. `accept_partial=false`. |
| `questdb` | 9.2.0, 9000 | omit | `/write`; auto-created table stores µs. Preset rejects unsigned fields. |
| `victoriametrics` | single-node v1.128.0, 8428 | omit | `/write`; millisecond numeric samples, `measurement_field` metric names by default; tags become labels. Not an LP archive. |
| `greptimedb` | standalone v0.17.0, 4000 | required, e.g. `public` | `/v1/influxdb/write`; ns, including unsigned fields. |
| `tdengine` | 3.3.6.13 taosAdapter, 6041 | required | `/influxdb/v1/write`; pre-create a database with `PRECISION 'ns'`. Tested two adjacent ns, a tag and float. Requires `authorization_env` (tested Basic). |
| `cnosdb` | community-2.4.3.4, 8902 | required | `/api/v1/write`; tested two adjacent ns, a tag and float in `public`. Requires `authorization_env` (tested Basic). |

**Precision matters.** QuestDB and VictoriaMetrics reject sub-µs and sub-ms input respectively in the CLI by default. `destination.allow_precision_loss: true` explicitly permits sending such points; the server may collapse distinct timestamps. Do not use it for a lossless migration. VictoriaMetrics can silently coerce fields even after responding 204. Its preset rejects strings, booleans and integers outside ±(2⁵³−1), but numeric storage can still be lossy. These checks run after transformation, including in `--dry-run`. A custom `http_url` bypasses preset checks.

**Check row shape before a full load.** TSM and Flux produce separate LP lines for different fields of a single point. Some targets append separate rows or replace a row rather than merging the fields. The CLI does not pivot or deduplicate them. Check your table's keys, type mapping, server retention, timestamp precision, conflict rules and metric name collisions using a small representative window. A 2xx response is not readback verification. Use one writer if ordering matters, especially with repeated keys or auto-created schemas.

## Reproduce

Run `make targets` with Go, Docker, Python 3, Bash, base64 and curl. This uses fresh loopback-only containers, not your configured servers. `scripts/targets.py` exports from InfluxDB OSS 2.7.12, verifies the LP file and then queries stored tags, values, types and timestamps on the first five products. Each field type has its own measurement. Tests opt into expected timestamp truncation on QuestDB and VictoriaMetrics and restrict the selected types per target. `scripts/extra_targets.sh` uses LP fixtures and SQL readback on the last two. Neither test claims full multi-field reconstruction or production throughput.
