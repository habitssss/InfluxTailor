# Performance measurements

## First pass: local export (historical results)

Measured on an Apple M2 Pro (darwin/arm64, Go 1.27.5), against `2903b88` with the same benchmark code. Values are medians of three Go benchmark runs. [Raw times, allocation counts, and allocated bytes](benchmark.csv) are per operation, not per point.

| Job | Input → output points | Before | After | Speedup |
| --- | ---: | ---: | ---: | ---: |
| TSM, 10 Hz, one hour from a week | 6,048,000 → 36,000 | 2,216.41 ms | 16.58 ms | 133.67× |
| TSM, 1 Hz, one hour from a week | 604,800 → 3,600 | 223.01 ms | 7.23 ms | 30.87× |
| TSM, 1 Hz, full week | 604,800 → 604,800 | 464.24 ms | 45.35 ms | 10.24× |
| LP, 1 Hz, full week | 604,800 → 604,800 | 421.64 ms | 57.12 ms | 7.38× |
| Original LP benchmark, repeated row | 10,000 → 10,000 | 12.22 ms | 6.97 ms | 1.75× |

The 100× result is specific to a selective local export, not a general throughput claim. The generated week contains one series, one floating-point field, changing timestamps and values, and up to 1,000 samples per TSM block. The one-hour jobs select `[72h, 73h)` from that week. Each iteration opens the source, runs the pipeline, writes an uncompressed LP file, syncs it, and replaces the output. Fixture generation and final byte comparisons are outside the timed loop. The benchmark does not flush the OS cache between iterations. There is no network, script, or compression. Disk latency, series cardinality, tombstones and selectivity all affect speed.

The reader checks block CRCs even for data outside the requested range. When no tombstones are present it can count timestamps in excluded blocks without decoding each value. For numeric and boolean blocks without scripts or tombstones, it reuses typed buffers and validates the escaped key and field once per series/field. More complex inputs use the regular encoder. A separate fast path validates simple canonical LP lines in place when no filtering or transformation is requested.

## Second pass: expanded workloads

These measurements compare the working tree **after the first pass** with the new implementation, not with `2903b88`. The first pass was a local snapshot, not a separate Git release. Same host and Go version. Both snapshots used identical benchmark fixtures. Times and memory columns are independent medians from five runs, `-benchtime=300ms`. Values below 1× indicate slower runs. [Raw data](benchmark-rounds.csv).

| Benchmark | Before (ms) | After (ms) | Speedup | Allocated bytes/op | Allocations/op |
| --- | ---: | ---: | ---: | ---: | ---: |
| Export/LP | 57.75 | 40.84 | 1.41× | 1,121,514 → 597,366 | 39 → 42 |
| Export/TSM | 44.47 | 21.18 | 2.10× | 1,225,427 → 5,121,745 | 682 → 360 |
| Export/TSMHour | 6.77 | 7.14 | 0.95× | 1,225,503 → 681,974 | 682 → 80 |
| TSMHour10Hz | 16.53 | 16.43 | 1.01× | 1,575,827 → 858,120 | 6,125 → 80 |
| Pipeline | 6.34 | 6.91 | 0.92× | 1,121,589 → 597,417 | 40 → 42 |
| Workload/MultiLP | 53.55 | 14.09 | 3.80× | 26,721,770 → 597,480 | 200,042 → 42 |
| Workload/AddTags | 55.71 | 8.39 | 6.64× | 39,121,757 → 598,044 | 700,042 → 55 |
| Workload/StringTSM | 40.69 | 9.00 | 4.52× | 33,612,820 → 1,081,987 | 550,257 → 123 |
| Workload/Tombstones | 31.54 | 8.31 | 3.79× | 25,458,868 → 776,637 | 369,223 → 96 |
| Workload/GzipFile | 14.40 | 13.21 | 1.09× | 2,197,660 → 1,673,498 | 53 → 56 |
| Workload/GzipHTTP | 19.07 | 14.15 | 1.35× | 109,537,525 → 2,148,971 | 10,850 → 8,737 |
| Workload/JavaScript | 24.89 | 22.02 | 1.13× | 26,946,472 → 25,142,306 | 406,158 → 396,161 |
| Workload/WASM | 18.32 | 15.11 | 1.21× | 19,377,779 → 15,453,486 | 120,594 → 65,601 |
| Workload/Flux | 36.32 | 26.30 | 1.38× | 27,195,340 → 16,395,566 | 548,770 → 298,776 |

The first five benchmarks use the same data as the first pass. The `Workload` group uses 50,000 records except for JavaScript and WASM, which process 5,000. MultiLP cycles through 20 rooms, two tags and three fields. AddTags reuses a single series. StringTSM cycles through three text values. Tombstones removes 10,000 points from 50,000. The file benchmarks compare the final output byte for byte (after decompression where needed). GzipHTTP sends 100 batches of 500 points to a local HTTP server that drains the body and responds with 204; it does not measure database ingestion. Flux measures annotated CSV parsing and point construction in memory, not query latency.

### Follow-up for short jobs

Short jobs showed small changes in both directions. We ran seven extra pairs with alternating execution order, using prebuilt test binaries, `-benchtime=400ms`. These results do not establish a consistent speedup for small jobs. File sync and atomic publication remain enabled. [Raw paired runs](benchmark-retest.csv).

| Benchmark | Before (ms) | After (ms) | Speedup | Allocated bytes/op | Allocations/op |
| --- | ---: | ---: | ---: | ---: | ---: |
| Export/TSMHour | 6.80 | 6.71 | 1.01× | 1,225,603 → 682,077 | 683 → 81 |
| TSMHour10Hz | 16.80 | 16.78 | 1.00× | 1,575,833 → 858,133 | 6,125 → 80 |
| Pipeline | 6.24 | 5.91 | 1.05× | 1,121,593 → 597,419 | 40 → 42 |

### Implementation and trade-offs

- Large numeric and boolean TSM series with no script, time bounds or tombstones can use ordered parallel export to a local file. The job uses at most eight workers, limited by `GOMAXPROCS`. Each worker gets a 512 KiB output chunk for eight blocks. The **4 MiB limit applies only to encoded staging buffers**, not total process memory. Output is committed in index order. Oversized chunks fall back to serial encoding at the first uncommitted block. Set `GOMAXPROCS=1` to disable this path.
- Tests with 2, 4, 6 and 8 workers, and 4, 8 and 16 blocks per chunk, informed the defaults on this machine. They are not universal optima. The file writer uses a separate 512 KiB buffer. The full TSM job trades extra memory for throughput; the selective jobs use less memory than before.
- Typed decoders now handle strings and inclusive deletion ranges. Overlapping tombstones are merged without mutating the reader's index. CRC checks still run for excluded blocks.
- The LP reader caches one series/field prefix, validates changing values and timestamps, and falls back to the official parser for unsupported forms. The Flux reader reuses CSV records, copies metadata, and checks for tag changes before reuse. HTTP compression reuses the writer but gives each request its own body. Script execution remains serial.

To measure the complete current suite from the repository root:

```sh
go test -run '^$' -bench=. -benchmem -benchtime=300ms -count=5 .
```

## Compare the current code with the original baseline

Run from the repository root with Go 1.27.5 and the baseline commit available locally. This uses a temporary copy of the old source, not a checkout over your working tree.

```sh
baseline=$(mktemp -d)
git archive 2903b88 | tar -x -C "$baseline"
cp performance_test.go "$baseline/"
bench() {
  go test -run '^$' -bench='Benchmark(Pipeline|Export)$' -benchmem -benchtime=1s -count=3 .
  go test -run '^$' -bench='^BenchmarkTSMHour10Hz$' -benchmem -benchtime=1s -count=3 .
}
(cd "$baseline" && bench)
bench
```

Use `make bench` to run only the current version once. `make test` checks fast-path behavior against the general encoder, including field types, escaped keys, tombstones, CRC failures, and time boundaries. To fuzz the LP subset against the InfluxDB parser:

```sh
go test -run '^$' -fuzz=FuzzSimpleLP -fuzztime=30s .
```
