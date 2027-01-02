# Prometheus Remote Write v1

Use [the example job](../examples/targets/prometheus.yml) with a receiver that accepts
Remote Write v1. For Prometheus itself, start the server with
`--web.enable-remote-write-receiver`. Restrict access to the write endpoint.
Use a fresh receiver for testing: older samples can be rejected when the server
already has newer data, even if your input is correctly ordered.

```yaml
data_path: export.lp
write_workers: 1
destination:
  type: prometheus
  url: http://127.0.0.1:9090
  # authorization_env: IT_AUTH
  # allow_precision_loss: true
```

Supply the base URL, not the write endpoint. InfluxTailor appends `/api/v1/write`
and posts a protobuf `WriteRequest` compressed with Snappy **block** encoding.
Do not specify a database or enable `compress` (gzip). For authentication, set
`authorization_env` to the name of an environment variable containing the entire
Authorization header value. Use HTTPS when sending credentials.

## Mapping and input requirements

For example, the final line protocol point

```text
probe,room=A temp=23.5,count=3i 1710000000123000000
```

produces `probe_temp{room="A"}` = 23.5 and `probe_count{room="A"}` = 3 at
1710000000123 milliseconds since the Unix epoch. Accepted line counts are not
sample counts. No metric metadata is inferred.

- Each field becomes a separate metric named `measurement_field`, including
  fields named `value`. Measurements, field keys and tag keys must each match
  `[A-Za-z_][A-Za-z0-9_]*`. Tags become labels; keys beginning with `__` are
  reserved. Values must be nonempty UTF-8. Labels are sorted by name.
- Use finite floats or integers from −9007199254740991 to 9007199254740991.
  Strings and booleans are rejected. All samples are float64.
- Explicit nanosecond timestamps must align to milliseconds. Opting into
  `destination.allow_precision_loss: true` floors timestamps to milliseconds;
  it does not relax numeric checks or resolve collisions.
- Provide strictly increasing timestamps per output series and use serial
  writes. Avoid ambiguous mappings: `a_b` / `c` and `a` / `b_c` with identical
  tags both produce the same `a_b_c` series. The encoder checks for these
  collisions and non-increasing times **within each batch only**. Check ordering
  and uniqueness across batches, input files and previous imports yourself.
- Labels repeat for each distinct series. A 32 MiB uncompressed protobuf budget
  (including a conservative framing allowance) bounds batch expansion. Reduce
  `batch_size` or split wide points if necessary.

Run `--dry-run` first to exercise the encoder without posting. This cannot
check receiver limits, retention, or existing series. To verify a local round
trip, run `scripts/promrw.sh` with Go, Docker, curl and Python 3 installed. The
script uses an ephemeral loopback port, writes two multi-field points and checks
both series, labels, values and adjacent millisecond timestamps via PromQL.
