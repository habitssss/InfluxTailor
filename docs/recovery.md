# Resumable database imports

Start with [examples/recover.yml](../examples/recover.yml). Use a private directory for the checkpoint; never put it in a database directory. Prepare the target database first. Keep the original input immutable until verification is complete.

```sh
./bin/influxtailor --config examples/recover.yml --dry-run
./bin/influxtailor --config examples/recover.yml --runtime-stats
# After a failure, inspect the destination and repeat exactly the same command.
```

**Delivery is at least once, not exactly once.** A response can be lost after a commit; a crash can happen after an acknowledgement but before saving progress. A partially acknowledged concurrent window is replayed in full. For append-only targets this can create duplicates. Do not enable retries or automatic resume for such jobs without a deduplication plan. Keep `write_workers: 1` when order matters. A successful HTTP response is not a guarantee of durability or correct schema mapping.

## Checkpoints

* Opt in with `checkpoint_path: import-progress.json` on Linux, macOS or FreeBSD. Supports regular LP, gzip LP and TSM file/directory inputs, including `data_paths`, and HTTP or TimescaleDB COPY outputs. Not supported for stdin, scripts, live queries or file outputs. Export to an immutable LP file first for non-repeatable sources or transforms. Dry runs scan the full input without consulting or modifying the checkpoint.
* After all batches in a window are acknowledged (HTTP or a successful TimescaleDB COPY), the client syncs a private temporary file, renames it and syncs the parent directory. The window is at most `write_workers` batches. This costs extra I/O; tune batch size, not durability. A `.lock` sidecar uses a nonblocking advisory lock released by process exit. Do not delete the lock while a writer is running. Use a local filesystem supporting flock, atomic rename and directory fsync.
* Previously completed files are skipped. Plain LP seeks to a byte offset; gzip replays decompression up to that offset in the current file. TSM resumes at a series key, block and sample, rechecking the block CRC. Split very large gzip archives to bound replay cost. The process counters refer to this invocation only.
* State includes a versioned fingerprint of config, file paths, sizes and mtimes, including TSM tombstones, plus a checksum. No authorization values are stored. This **does not** detect all content changes, e.g. replacement with identical metadata, credentials pointing to another tenant or a restored/cleared destination. Keep the snapshot, binary, target and tenant fixed. Never edit the cursor. Use a fresh path for a deliberately new import. A completed state makes a repeat run a no-op. Validate destination data before retiring it.

## Retry and tuning

`max_retries` defaults to zero; 1–10 enables that many additional attempts per batch. Eligible errors include connection failures, timeouts, EOF, HTTP 408, 429, 500, 502, 503 and 504. Backoff starts at 250 ms and doubles up to 10 s plus jitter. The failed request respects `Retry-After` seconds and HTTP dates; an invalid value or wait above 60 seconds stops the job. Cancellation interrupts the wait. Permanent errors such as 400, 401, 403, 413 or 422 are not retried.

`adaptive: true` starts with one writer and half `batch_size`. Three consecutive successful windows increase concurrency by one and rows per batch by roughly 25%, up to the configured ceilings. Retries or a request exceeding one second halve both, to a minimum of one. This is client feedback, not a measurement of server CPU. Exhausted retries still fail. Defaults are fixed, serial and no retries. `--runtime-stats` prints heap, GC counts and cumulative pauses, goroutine count, new and reused HTTP connections every minute and at exit.

## Reproduce the checks

* `python3 -B scripts/restart_test.py`: local disposable InfluxDB 1.8.10, kill client during third batch, restart DB, inject 429 and 503 with Retry-After, then lose a successful response. First two batches stayed checkpointed; 8,000 remaining rows resumed, second rerun sent zero. Verified all 10,000 timestamps and integer values. This relies on the tested target's duplicate point behavior.
* `python3 -B scripts/ingest_bench.py --compare-adaptive`: fixed vs adaptive ABBA with one million generated rows per fresh DB. All four passed counts and sample checks. Local wall seconds 3.779, 2.901, 2.766, 1.885; unrelated tests overlapped. No consistent speed advantage established. Adaptive is for backpressure.
* `ROWS=30000000 bash scripts/tsm_soak.sh`: load a generated fixture into an actual server, wait for snapshot, stop it, copy shard, export and verify **every** point using a bitmap. Needs Docker and free space for both the database and LP. On the local M2 Pro, 6 TSM files yielded 90 million unique field lines (8,549,876,729 bytes) in 7.286 s for the export alone. The shard directory used 135,348 KiB. This is highly compressible generated data, not a production disk throughput benchmark.
* `python3 scripts/multidisk.py --binary ./bin/influxtailor /disk1/snapshot /disk2/snapshot` on Linux: read-only ABBA dry runs. Rejects shared or unidentifiable backing devices. Logs system-wide read-byte deltas per block device. Check for cache hits and unrelated load. Independent virtual devices alone cannot establish independent physical hardware. No multi-disk performance is claimed without suitable hardware.
