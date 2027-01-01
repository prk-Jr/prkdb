# Matched stream and keyed recovery, 23 December 2026

Task 2.15b.8, design §11.2 T5 passed locally at
`58baccdfea6e4222a0d7a2797aa3396dc5168b5d` on macOS arm64, Apple M3.
Stream open averaged **124.719 ms**. Keyed full replay averaged **446.591 ms**.
The ratio of the two sums was 0.27927 against the maximum of 1.0.
Every pair met the target. Linux wall time and instruction counts require
separate evidence. This result leaves T1 through T4 unchanged.

## Reproduction

Run on a quiet host from the worktree root with RECOVERY_BENCH_BYTES unset.

```sh
export CARGO_INCREMENTAL=0
export CARGO_TARGET_DIR="$(git rev-parse --show-toplevel)/target"
RECOVERY_BENCH_T5=1 cargo bench -p prkdb --bench recovery_bench
```

The release executable had SHA-256
`5ed453fc977fdb36c1c3b480ea4e62c48d2fb63b2a376216759d71dcedb974a3`.
No other cargo or rustc process was present at the checks before and after.

The comparison uses the keyed recovery benchmark's full replay path and
unique keys. Both Durably synced logs contain exactly 1,048,576 uncompressed
1 KiB values in batches of 1,000 with 576 in the last batch. Keys and framing
add physical bytes beyond the 1 GiB value payload. Both use 1 GiB segments.
There is no checkpoint. Unlike the historical Criterion sample, the matched
pair writes the exact final batch and excludes teardown from both timers.

After one warm open per path, the benchmark alternates which path opens
first. It measures each open through successful return. Outside the timer,
it checks full keyed replay without truncation, verifies the stream end,
and reads the final record on each path. No cache eviction is requested.
These observations describe warmed reopen latency.

## Raw measurements in nanoseconds

```csv
pair,records,keyed_first,keyed_ns,stream_ns
0,1048576,true,456967541,124765792
1,1048576,false,451670417,120689583
2,1048576,true,451430833,124150333
3,1048576,false,441845541,122857458
4,1048576,true,438212750,131043917
5,1048576,false,440933083,121325958
6,1048576,true,450702167,125835792
7,1048576,false,448086042,122434375
8,1048576,true,440089959,132952000
9,1048576,false,445976083,121132416
```
