# Bounded Linux write soak

Run only on a test host with Docker, Python 3, GNU time, and enough free space. Use a **private, empty working directory** on the same filesystem as Docker data. The script overwrites `job.json` there. It does not accept a database URL. It creates a fresh loopback-only InfluxDB 1.8.10 container and removes it and its anonymous volume at exit. No business database or existing data directory is mounted. This is a generated load on a real database, not a migration of production data.

Build `it` from the repository root and `lpgen` from `./cmd/lpgen` for the host architecture. Copy both binaries plus `scripts/linux_soak.py` and `scripts/soak_report.py` into the private directory. The Debian-based InfluxDB image must contain GNU timeout.

```sh
docker pull influxdb:1.8.10
python3 linux_soak.py > smoke.jsonl
python3 soak_report.py < smoke.jsonl
# Only with enough runtime and capacity:
python3 linux_soak.py --epochs 90 --parts 2 --rows 5000000 --workers 4 > ingest.jsonl 2> ingest.err
python3 soak_report.py < ingest.jsonl
```

The full command targets 900 million rows, with 10,000 interleaved devices, three numeric fields each, four HTTP writers, 5,000 lines per request, no gzip. The generator advances start timestamps between parts. Each epoch writes 10 million rows to a fresh database, queries counts for all three fields and checks one last point (including timestamp, tags and all values). Only after successful readback does the harness record a checkpoint and drop that disposable database. This tests continuous repeated ingestion **not** holding 104 GB at once, long-term compaction, durability after power loss, or verifying each individual value. `verified_lp_bytes` counts uncompressed LP inputs for epochs passing those checks; it does not measure on-disk storage or wire traffic.

The database has a two-vCPU quota and 4 GiB memory limit. The generator and client run at nice 10 with GOMAXPROCS=2 each. The harness checks for at least 20 GiB disk free and 4 GiB memory available before each part, not a hard disk quota. Individual client invocations time out at 300 seconds. Harness alarm: 13,200 seconds. Database expiry: 13,500 seconds. A nonzero exit, `complete: false` or `removed: false` requires checking stderr and container state. Do not count pending batches as verified. `verified_write_rows_s` includes LP generation, client launch and HTTP writes, excluding the readback and database reset. Reported RSS is the maximum GNU time RSS across completed CLI processes, excluding generator, page cache and database.

For a second, independent streaming check, use `data_path: "-"` and `output_path: unused.lp` in `stream.yml`, and run:

```sh
set -o pipefail
export GOMAXPROCS=2
/usr/bin/time -v nice -n 10 ./lpgen -rows 900000000 -series 1000000 2>generator.log |
  /usr/bin/time -v nice -n 10 ./it --config stream.yml --dry-run 2>reader.log
```

The two workloads can contend for CPU when run concurrently. The streaming test has no database writes or large input file. It is not a disk benchmark.

## Observations on Google Compute Engine

Linux x86-64, 4 vCPUs (Xeon 2.20 GHz), 15 GiB RAM, one 80 GB system disk. CLI cross-compiled with Go 1.27.5 (`CGO_ENABLED=0 GOOS=linux GOARCH=amd64`, `-trimpath -ldflags='-s -w'`). Concurrent workloads on a shared host, not dedicated capacity.

* Stream: both commands exited 0. 105,779,277,972 bytes; 900,000,000 read and prepared; 0 filtered; 791.71 seconds (~133.6 MB/s, 1.137 million lines/s). Maximum reader RSS 14,728 KiB; generator RSS 6,812 KiB. No HTTP writes on this path.
* InfluxDB 1.8.10: all 90 checkpoints passed. 900,000,000 rows (103,978,701,720 uncompressed LP bytes) in 8,757.545 seconds including checks and resets. Write-phase throughput 105,548 rows/s, end-to-end 102,769 rows/s. Maximum CLI RSS 27,056 KiB. Exit status 0, no pending batches, container removed. These are **180 separate CLI invocations**. The results predate the optional resume and adaptive controls.

## Single-process endurance test

Copy `scripts/single_process.py` alongside `linux_soak.py` and the new binaries in a fresh private Linux directory. Run `python3 -B single_process.py --seconds 21610 > progress.jsonl 2> errors.log`. This is a separate, paced workload (1,000 rows/s) for observing one PID for at least six hours, not a throughput benchmark. `client.log` includes Go heap, GC, goroutine and connection counters once per minute and at exit. `progress.jsonl` includes RSS and disk samples, final counts and a sample check. Require exit 0, `complete` and `removed` before counting it as passed. A smoke test with `--seconds 10` passed 10,000 rows with one new connection and nine reuses.
