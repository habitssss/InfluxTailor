# Apache IoTDB 1.3.7 (tree model)

Use `examples/targets/iotdb.yml` with `export.lp` in the working directory. Enable `enable_rest_service=true` and use the default **millisecond** timestamp precision on IoTDB. The URL is the REST base (default port 18080), not the native RPC port. Use HTTPS outside a trusted loopback test. Set `IT_AUTH` to the entire `Authorization` value (`Basic ` followed by base64 of `username:password`). Do not enable `compress`.

```sh
./bin/influxtailor --config examples/targets/iotdb.yml --dry-run
./bin/influxtailor --config examples/targets/iotdb.yml
```

Choose a database path such as `root.demo`. After `root`, each node must start with an ASCII letter or underscore and contain only ASCII letters, digits and underscores. Provision the database and non-aligned series with appropriate write permissions, or allow automatic schema creation. Dry run validates and encodes the final LP locally; it cannot check server schema, permissions or precision.

## Mapping

Each point becomes one row in `POST /rest/v2/insertRecords`. Names use lowercase hex of the decoded LP bytes, avoiding path delimiters and quoting. Each Influx series gets a single device node: `m_<measurementHex>` followed by `_t_<keyHex>_<valueHex>` for each tag in sorted key order. Tags are part of device identity, not IoTDB tag metadata. Each field becomes `f_<fieldKeyHex>`. For example, `m,k=A i=2i 1000000` writes INT64 `2` at millisecond `1` to `root.demo.m_6d_t_6b_41.f_69`.

Signed integers, floats, booleans and UTF-8 strings map to INT64, DOUBLE, BOOLEAN and TEXT. Unsigned fields, duplicate field names and conflicting types on one path within a batch fail locally. Keep types stable across batches. Sub-millisecond times fail unless `destination.allow_precision_loss: true` is set. That option floors timestamps to milliseconds, including before the Unix epoch. Distinct samples can then overwrite each other; avoid duplicate path/timestamp pairs, especially with parallel writes.

Only HTTP 2xx with JSON `code: 200` counts as success. IoTDB can apply some rows even when the response reports an error. Check the target before replaying failed batches.

Run `scripts/iot-smoke.sh` from the repository root to test a disposable loopback-only `apache/iotdb:1.3.7-standalone` container. It checks types and values by querying back both devices and verifies rejection of a schema conflict. Requires Docker, Go, curl and Python 3; removes the container and its anonymous volumes on exit.
