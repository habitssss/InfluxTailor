# Scaling and correctness checks

All timings below are local Apple M2 Pro, 16 GiB, macOS arm64, Go 1.27.5. The data is generated, not a production archive. The Docker tests use loopback ports. Other local tests were running during parts of the measurements. Treat rates as workload-specific, not guaranteed capacity.

## Streaming LP

`bash scripts/stream_bench.sh` generates 900,000,000 rows over 1,000,000 interleaved device series. Each row has three numeric fields and an explicit ns timestamp. The single-stream run generated 105,779,277,972 bytes. The reader reported `read=900000000 filtered=0 prepared=900000000 http_accepted=0 elapsed=2m28.293s`, about 6.07 million lines/s (713 MB/s). `/usr/bin/time -l` reported 16,629,760 bytes maximum resident set size for the CLI, excluding the generator. This was a stdin **dry run**, including input generation and pipe overhead, without any output file, database or network. The separate script builds both programs and uses low priority and `GOMAXPROCS=2` per process; the original single-stream run used the system default GOMAXPROCS.

`STREAMS=4 ROWS=2150000000 bash scripts/stream_bench.sh` ran **four independent processes**, each with 1,000,000 series and a separate time window, concurrently on the same machine. All four finished with 2,150,000,000 lines read and prepared per process and none filtered. Each stream generated 252,694,941,838 bytes. In 384 wall seconds the aggregate was **1,010,779,767,352 bytes and 8,600,000,000 lines**, about 2.63 GB/s across the four processes. This is neither a single-process result nor a TB file, multi-disk scan or TB-scale database import. Individual CLI times were 382.973, 382.989, 383.569 and 382.974 seconds.

## Actual database ingestion

`python3 -B scripts/ingest_bench.py` generates a 115,531,890-byte LP file (1,000,000 lines, 10,000 devices, 3 numeric fields). Each test gets a fresh InfluxDB 1.8.10 Docker container. Batches are 5,000 lines, uncompressed. After each CLI run the script queries the counts of **all three fields** and a specific last point, including its tags, ns time and values. Timings include CLI startup and input reading, not server startup, data generation or verification.

| Run | HTTP writers | Wall s | Lines/s |
|---:|---:|---:|---:|
| 1 | 1 | 6.753 | 148,082 |
| 2 | 4 | 1.921 | 520,607 |
| 3 | 4 | 1.813 | 551,506 |
| 4 | 1 | 5.575 | 179,359 |

Ratio of mean durations: 3.30×. All four passed. This is short-run ingestion, not a sustained compaction or durability test. With more than one writer, a batch can finish before earlier batches. The producer waits for a free slot before copying the next batch. Memory grows with writer count and compression buffers, not total row count. Cancellation and 2xx counters cannot establish exactly which points persisted; always check the destination before resuming.

## High cardinality and concurrency microbenchmarks

[Raw runs](scaling.csv). Median rows/s across three runs, `-benchtime=1x`. For the comparison use the same `BenchmarkCardinality` and `cardinalityLine` functions on `37801b0`. These file-to-file jobs visit every device twice, round-robin. They verify every output line after timing. The tag case overwrites `region` and adds `site`. The fast path now merges already sorted keys with pre-escaped additions instead of creating and sorting a map on every miss. It retains only the latest validated prefix, not a per-device index.

| Devices | No tag updates: before → after | Tag updates: before → after |
|---:|---:|---:|
| 10,000 | 1,018,808 → 2,879,873 | 536,521 → 2,503,743 |
| 100,000 | 4,346,814 → 7,231,595 | 672,554 → 5,773,123 |
| 1,000,000 | 5,894,185 → 9,187,470 | 856,245 → 6,746,255 |

For 2,000,000 tagged rows, total allocated bytes per job declined from about 1.80 GB to 598,400 bytes. This is cumulative Go allocation, **not** peak memory.

| Workers | Plain LP read | Gzip LP read | Mock HTTP write |
|---:|---:|---:|---:|
| 1 | 8,972,466 | 5,896,321 | 150,513 |
| 2 | 8,596,404 | 7,010,984 | 312,812 |
| 4 | 8,758,645 | 6,939,625 | 654,557 |
| 8 | 8,779,166 | 6,815,820 | 1,224,748 |

Read test: eight files, 25,000 points each, on **one** local SSD, including atomic output. Two workers helped gzip but not plain LP. Not a multi-disk benchmark. For multiple roots `read_workers` reserves one slot for the current file, then prioritizes other paths. LP/gzip uses 256 KiB buffers and pipes with backpressure. TSM lookahead warms up to a 4 MiB prefix and a 256 KiB tail; decoding and script state remain ordered. Input preflight stores file metadata proportional to file count. Mock HTTP test: 64 requests of 1,000 lines to a loopback receiver with 5 ms simulated service time; **no database**.

```sh
go test -run '^$' -bench '^Benchmark(Cardinality|MultiCardinality|WriteWorkers)$' -benchtime=1x -count=3 .
```
