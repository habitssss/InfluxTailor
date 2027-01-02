# Typed exports and protocol adapters

These are **outputs**. The same job may read a live InfluxDB 2 bucket, offline TSM, LP, gzip LP or stdin. Run any transforms before encoding. There is no need to materialize `export.lp` when migrating directly. A dry run checks data and settings locally, not permissions, retention or remote schema. It does not open the destination or create a checkpoint.

| Output | Example | Tested | Mapping |
|---|---|---|---|
| ClickHouse HTTP | [YAML](../examples/targets/clickhouse.yml) · [DDL](../examples/targets/clickhouse.sql) | 25.8.33.6, plain and gzip | JSONEachRow, ns |
| TimescaleDB | [YAML](../examples/targets/timescaledb.yml) · [DDL](../examples/targets/timescaledb.sql) | 2.20.3 on PostgreSQL 17 | binary COPY, integer ns hypertable |
| Apache IoTDB | [YAML](../examples/targets/iotdb.yml) · [Setup and naming](iot.md) | 1.3.7 standalone | tree model REST v2 `insertRecords`, ms; no unsigned fields |
| Prometheus Remote Write v1 | [YAML](../examples/targets/prometheus.yml) · [Setup and limits](promrw.md) | Prometheus 3.5.0 | protobuf + Snappy block, ms, numeric only, one writer |
| Apache Parquet | [YAML](../examples/targets/parquet.yml) | PyArrow 23.0.1 | ns, uncompressed or Zstd |

IoTDB and Prometheus reject timestamps that are not aligned to milliseconds unless `destination.allow_precision_loss: true` is explicit. Collisions can overwrite data or cause rejection. Ensure IoTDB uses millisecond precision. For Prometheus, ensure strictly increasing times per series even across batches. Do not enable HTTP gzip for either protocol.

## ClickHouse, TimescaleDB and Parquet share a long schema

Each **field** becomes one row. An LP point with three fields creates three rows; TSM and Flux already present individual fields. No dynamic SQL columns, implicit pivots or per-measurement table creation are needed. Counters `prepared`, `http_accepted` and `copy_accepted` count input LP lines after transformation, not expanded fields.

| Column | Meaning |
|---|---|
| `time_ns` | Signed 64-bit Unix nanoseconds; not a rounded SQL timestamp |
| `measurement`, `field_key` | Decoded measurement and field name |
| `tags_json` | JSON object (UTF-8 string for ClickHouse/Parquet, JSONB for TimescaleDB) |
| `field_type` | `float`, `int`, `uint`, `bool` or `string` |
| `float_value`, `int_value`, `uint_value`, `bool_value`, `string_value` | Exactly one populated value. NULL differs from zero, false and empty string. Unsigned values use `UInt64`, `NUMERIC(20,0)` or Parquet unsigned 64-bit respectively. |

Use UTF-8 without NUL. A single LP line including newline must fit in 8 MiB. A wide point can expand into many rows: reduce `batch_size` if an encoded batch exceeds the additional 32 MiB budget (estimated for COPY). Avoid enabling retries or checkpoints for append-only tables without a deduplication plan: after an ambiguous failure the last window may be replayed. See [recovery](recovery.md).

### ClickHouse

Provision the database and run the supplied DDL once, for example `clickhouse-client --multiquery < examples/targets/clickhouse.sql`. The example uses `default.influx_points`. Choose simple identifiers (letters, digits, underscore, no leading digit, max 63 characters). Set `IT_AUTH` to the complete HTTP authorization value, e.g. Basic authentication, or omit `authorization_env` if permitted on an isolated local server. Use TLS remotely. The client uses `wait_end_of_query=1` and rejects unexpected response content or an exception header even with HTTP 200. Keep inserts synchronous.

```sh
./bin/influxtailor --config examples/targets/clickhouse.yml --dry-run
./bin/influxtailor --config examples/targets/clickhouse.yml
```

### TimescaleDB

Run `psql -v ON_ERROR_STOP=1 -f examples/targets/timescaledb.sql` in the intended database with appropriate DDL privileges, then use a least-privilege writer. The sample hypertable uses integer time with a one-day chunk interval. Supply `IT_PG_DSN` via a secret manager (e.g. `postgresql://writer@db.example.org:5432/metrics?sslmode=verify-full` with password from a protected pgpass file). Never put passwords in YAML. `dsn_env` is the variable name, not a URL. The destination is `public.<table>` in that database. One COPY per batch, 60-second context, no HTTP compression, adaptive mode, automatic retries or parallel writers. A checkpoint is advanced only after COPY returns the expected field count. The fingerprint includes host, port, database and user, not the password.

```sh
./bin/influxtailor --config examples/targets/timescaledb.yml --dry-run
./bin/influxtailor --config examples/targets/timescaledb.yml
```

For either SQL destination, check `SELECT field_type, count(*) FROM influx_points GROUP BY field_type` and compare exact field values and `time_ns` on a small representative window before scaling up.

### Parquet

Use a lowercase `.parquet` suffix on `output_path`. `compress: true` selects internal Zstd, not gzip. `.parquet.gz` is rejected. The writer flushes bounded row groups and uses the same temporary-file, sync and publish path as LP. No file checkpoint or append mode. There is no Parquet input adapter.

```yaml
data_path: examples/sample.lp
output_path: export.parquet
compress: true
```

## Reproduce

`make formats` runs fresh loopback Docker instances and reads back stored data. Requires Go, Docker, curl, Bash, Python 3, and `uv` for independent PyArrow verification. Run `python3 -B scripts/columnar.py` directly if PyArrow is already installed. The SQL and Parquet fixtures check both adjacent nanoseconds, escaped tags, Unicode, zero, false, empty strings, NULLs, signed minimum, unsigned maximum and an integer above 2⁵³. A further 100,000 Parquet rows verify ordered values across multiple row groups. TimescaleDB runs the same checkpointed job twice. IoTDB checks a server-side schema conflict, and PromQL checks labels, samples and timestamps. These small interoperability tests do not establish large-load performance.
