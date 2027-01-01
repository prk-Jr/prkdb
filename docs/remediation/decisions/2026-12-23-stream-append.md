# Stream performance evidence, 23 December 2026

Task 2.15b.8 remains open. These results use the uncompressed Linux
[WAL probe](https://github.com/prk-Jr/prkdb/actions/runs/37112266956) on
`797f8c679b1d9f6922f4afb1fe0fff4ba928735e`. The GitHub-hosted runner used Ubuntu 24.04.5. The raw rows below retain the
original repetition order within each cell. Each ratio compares the same
repetition number in the two cells. All repetitions must meet the target
for an unqualified pass. Ordinary WAL rules do not cover the stream targets.

## Targets T1 through T4

| Target and workload | Rep 1 | Rep 2 | Rep 3 | Result |
|---|---:|---:|---:|---|
| T1 durable/1w/1k | 0.9654 | 0.9603 | 0.9888 | Pass |
| T1 durable/1w/64k | 1.2392 | 1.1001 | 1.1557 | Pass |
| T1 durable/64w/1k | 1.1899 | 1.0461 | 1.0276 | Pass |
| T1 durable/64w/64k | 1.0094 | 0.9986 | 0.9969 | Pass |
| T1 fast/1w/1k | 0.9550 | 0.9438 | 0.9555 | Miss |
| T1 fast/1w/64k | 1.2635 | 1.2265 | 1.2335 | Pass |
| T1 fast/64w/1k | 0.9985 | 0.9988 | 0.9927 | Pass |
| T1 fast/64w/64k | 1.0002 | 1.0204 | 1.0043 | Pass |
| T2 batch scaling | 58.0675 | 56.7902 | 52.9912 | Pass |
| T3 tail | 0.0768 | 0.0759 | 0.0757 | Miss |
| T3 cold | 0.8856 | 0.8869 | 0.8856 | Pass |
| T4 retention | 1.5056 | 1.0162 | 1.2127 | Miss |

- T1 requires single-record stream throughput of at least 0.95 times raw
  WAL throughput. Fast, one writer, 1 KiB missed once.
- T2 requires at least 50 times as many records per second with 100 records
  per append for Durable, one writer, 1 KiB.
- T3 compares tail to page-cache pread (17,210 MB/s, minimum 50%) and
  cold to cold pread (466 MB/s, minimum 30%). Each pread uses 1 MiB.
- T4 limits the retention p99 to 1.2 times ordinary append p99. The three
  measurement windows removed 267, 261 and 268 segments respectively.
  Warmup removals are excluded.

No causal attribution follows from these ratios. Keep the misses open for
maintainer review. The later read profile on the phase branch
contains separate evidence. No threshold or production path changes here.

## T5 recovery

This Linux probe contains no timed 1 GiB reopen pair. T5 is unjudgeable
from this run. Keep any subsequent paired recovery evidence separate and
record its exact revision, operating system and timing boundaries.

## Instruction counts

The first completed [Linux instruction probe](https://github.com/prk-Jr/prkdb/actions/runs/37113043496)
measured 331,954 instructions for bench_stream_append_100 and 508,749 for
bench_stream_read_100. Batch encode and decode measured 5,859 and 1,102.
The respective 56.7× and 462× ratios clear the existing provisional 3× and
10× coverage floors. Preserve both floors and the independent 5% regression
rule. A single revision cannot establish a regression verdict.

## Linux observations

Each triple lists the three raw observations for that column. Single-record
and raw WAL workloads have one record per operation.

| Cell | Ops/s | MB/s | p50 µs | p99 µs | p99.9 µs | Records/s |
|---|---|---|---|---|---|---|
| wal_durable/1w/1k | 3409 / 3430 / 3567 | 3.5 / 3.5 / 3.7 | 265.2 / 269.0 / 255.9 | 584.0 / 572.7 / 565.8 | 2067.9 / 2252.6 / 1906.1 | 3409 / 3430 / 3567 |
| wal_fast/1w/1k | 24012 / 24772 / 24609 | 24.6 / 25.4 / 25.2 | 38.0 / 37.4 / 37.2 | 55.7 / 52.9 / 59.2 | 565.1 / 562.9 / 548.4 | 24012 / 24772 / 24609 |
| wal_durable/64w/1k | 75627 / 85995 / 89709 | 77.4 / 88.1 / 91.9 | 811.9 / 685.0 / 679.8 | 1580.8 / 2073.9 / 1210.0 | 3245.4 / 3893.2 / 2729.7 | 75627 / 85995 / 89709 |
| wal_fast/64w/1k | 379462 / 380092 / 382093 | 388.6 / 389.2 / 391.3 | 85.7 / 84.8 / 84.3 | 167.6 / 169.0 / 164.5 | 23024.6 / 23432.4 / 23197.3 | 379462 / 380092 / 382093 |
| wal_durable/1w/64k | 1802 / 1998 / 1959 | 118.1 / 130.9 / 128.4 | 539.6 / 468.6 / 486.1 | 939.1 / 1329.0 / 979.8 | 2487.8 / 2299.6 / 2306.2 | 1802 / 1998 / 1959 |
| wal_fast/1w/64k | 5017 / 5090 / 5147 | 328.8 / 333.6 / 337.3 | 169.5 / 167.5 / 165.6 | 1864.7 / 1852.9 / 1911.8 | 2455.8 / 2496.9 / 2423.0 | 5017 / 5090 / 5147 |
| wal_durable/64w/64k | 6153 / 6220 / 6208 | 403.3 / 407.7 / 406.8 | 6511.2 / 6280.3 / 5876.8 | 39817.5 / 38450.5 / 41850.7 | 42589.6 / 40037.2 / 43852.0 | 6153 / 6220 / 6208 |
| wal_fast/64w/64k | 6293 / 6223 / 6272 | 412.4 / 407.9 / 411.0 | 4397.3 / 4413.5 / 4339.0 | 53104.8 / 52716.5 / 50656.4 | 54596.3 / 55307.2 / 53262.9 | 6293 / 6223 / 6272 |
| stream_append/durable/1w/1k/b1 | 3291 / 3294 / 3527 | 3.4 / 3.4 / 3.6 | 274.6 / 272.4 / 258.9 | 871.4 / 665.7 / 569.1 | 2155.0 / 2068.8 / 2033.2 | 3291 / 3294 / 3527 |
| stream_append/durable/1w/1k/b100 | 1911 / 1871 / 1869 | 195.7 / 191.6 / 191.4 | 498.2 / 500.2 / 503.5 | 1021.2 / 853.1 / 925.2 | 2332.1 / 2358.4 / 2503.4 | 191100 / 187067 / 186900 |
| stream_append/fast/1w/1k/b1 | 22932 / 23381 / 23515 | 23.5 / 23.9 / 24.1 | 40.5 / 39.8 / 39.5 | 56.2 / 54.9 / 59.6 | 554.7 / 540.7 / 532.0 | 22932 / 23381 / 23515 |
| stream_append/fast/1w/1k/b100 | 4002 / 4002 / 3987 | 409.8 / 409.8 / 408.2 | 170.0 / 183.3 / 171.4 | 2510.2 / 2454.9 / 2526.4 | 13419.5 / 12336.0 / 12350.6 | 400233 / 400200 / 398667 |
| stream_append/durable/64w/1k/b1 | 89986 / 89959 / 92185 | 92.1 / 92.1 / 94.4 | 677.0 / 683.2 / 665.5 | 1197.5 / 1494.1 / 1148.8 | 2986.6 / 2487.8 / 2523.1 | 89986 / 89959 / 92185 |
| stream_append/durable/64w/1k/b100 | 3904 / 3883 / 3883 | 399.8 / 397.6 / 397.6 | 7888.0 / 8173.6 / 7989.1 | 48082.1 / 48596.7 / 48228.9 | 48360.0 / 49047.5 / 49457.4 | 390400 / 388267 / 388267 |
| stream_append/fast/64w/1k/b1 | 378876 / 379620 / 379305 | 388.0 / 388.7 / 388.4 | 96.1 / 94.6 / 96.6 | 200.6 / 194.9 / 203.3 | 23338.2 / 23996.6 / 22972.9 | 378876 / 379620 / 379305 |
| stream_append/fast/64w/1k/b100 | 3869 / 3934 / 3883 | 396.2 / 402.8 / 397.6 | 4985.2 / 4979.1 / 4933.6 | 54724.9 / 54173.9 / 54034.4 | 55713.9 / 55140.7 / 54514.0 | 386867 / 393367 / 388267 |
| stream_append/durable/1w/64k/b1 | 2233 / 2198 / 2264 | 146.3 / 144.1 / 148.4 | 426.0 / 431.4 / 421.4 | 744.7 / 867.0 / 688.5 | 2123.4 / 2179.0 / 2134.8 | 2233 / 2198 / 2264 |
| stream_append/durable/1w/64k/b100 | 63 / 63 / 63 | 410.7 / 410.7 / 410.7 | 5722.1 / 5797.2 / 5752.4 | 52173.8 / 52237.1 / 52474.3 | 53268.9 / 52880.9 / 53656.2 | 6267 / 6267 / 6267 |
| stream_append/fast/1w/64k/b1 | 6339 / 6243 / 6349 | 415.5 / 409.2 / 416.1 | 124.7 / 120.8 / 128.8 | 2090.1 / 2204.0 / 2079.6 | 3363.1 / 4092.6 / 3029.2 | 6339 / 6243 / 6349 |
| stream_append/fast/1w/64k/b100 | 63 / 62 / 63 | 410.7 / 406.3 / 412.9 | 3310.5 / 3627.0 / 3272.4 | 97437.9 / 96689.1 / 98631.7 | 98372.6 / 96911.9 / 99282.9 | 6267 / 6200 / 6300 |
| stream_append/durable/64w/64k/b1 | 6211 / 6211 / 6189 | 407.0 / 407.0 / 405.6 | 4967.5 / 5207.2 / 4923.6 | 43790.2 / 45081.0 / 45130.2 | 45639.1 / 46320.1 / 46131.3 | 6211 / 6211 / 6189 |
| stream_append/durable/64w/64k/b100 | 63 / 63 / 63 | 410.7 / 410.7 / 410.7 | 1018079.0 / 1017082.5 / 1016125.6 | 1055280.0 / 1052997.6 / 1052009.5 | 1055477.6 / 1053180.6 / 1053020.8 | 6267 / 6267 / 6267 |
| stream_append/fast/64w/64k/b1 | 6294 / 6350 / 6299 | 412.5 / 416.2 / 412.8 | 3009.7 / 3030.0 / 3015.6 | 53290.2 / 53227.1 / 53509.0 | 55098.9 / 54515.2 / 54934.5 | 6294 / 6350 / 6299 |
| stream_append/fast/64w/64k/b100 | 63 / 63 / 63 | 410.7 / 410.7 / 415.1 | 1012006.6 / 1013514.0 / 1011797.4 | 1093417.4 / 1093476.1 / 1091452.8 | 1093984.5 / 1094349.5 / 1092798.7 | 6267 / 6267 / 6333 |
| stream_append_retention/durable/64w/1k/b1 | 85520 / 83708 / 85820 | 87.6 / 85.7 / 87.9 | 680.8 / 711.4 / 689.7 | 1802.9 / 1518.3 / 1393.1 | 3827.5 / 2925.1 / 2720.2 | 85520 / 83708 / 85820 |
| stream_read/tail/1k | 1276 / 1261 / 1258 | 1322.0 / 1306.4 / 1303.6 | 747.0 / 759.6 / 761.9 | 1224.0 / 1229.7 / 1213.6 | 1803.2 / 1844.5 / 1814.2 | 1291058 / 1275803 / 1273091 |
| stream_read/cold/64k | 423 / 424 / 423 | 412.7 / 413.3 / 412.7 | 962.5 / 964.7 / 893.2 | 30102.6 / 30112.2 / 30890.6 | 46121.4 / 45637.8 / 45414.2 | 6297 / 6307 / 6297 |
