# Task 2.17 repeated indexed inserts

Keep KEY-02 open. The Mac diagnostic stopped at a noisy Fast 1 KiB
control. No replacement measurement or production change followed.

## Method

Compare 1baf1cb with 9f29d68 using Rust 1.100.0 on arm64 macOS.
The earlier growing-store Fast 100 B screen compared 1baf1cb with
6915234 and measured 13.512 versus 19.681 µs. To remove differences
in final index size, this diagnostic uses a fresh WAL for each process,
a four-worker Tokio runtime and 1,000 untimed inserts. The next 12,000
distinct IDs each receive a name modulo 1,000 and a 100-byte data field.
Timing includes formatting the name and entering the runtime for each insert.
Outside timing, flush, save the indexes, close, reopen and load them.
Check the full key/value map, expected JSON bytes, each primary record
and all 1,000 secondary lookup results.

Require one minute without competing compilers and monitor during the
runs. Each revision serves as its own control in four consecutive pairs,
reversing labels every pair. Compare the smaller median to the larger
within each order. The Fast floor is 0.95. The two orders scored 0.972
and 0.995 for the baseline and 0.996 and 0.985 for the candidate.
Then rotate the two ordinary and two instrumented executables across
four rounds. These short single-client diagnostics cannot qualify the
dedicated-host thresholds.

## Fast 100 B results

Mean microseconds per insert in each process, including the slow fourth round.

| Build | Round 1 | Round 2 | Round 3 | Round 4 | Median |
| --- | ---: | ---: | ---: | ---: | ---: |
| Baseline | 13.894 | 13.340 | 13.909 | 13.389 | 13.641 |
| Candidate | 20.326 | 19.147 | 20.280 | 34.326 | 20.303 |
| Baseline with probes | 13.396 | 15.222 | 13.497 | 13.543 | 13.520 |
| Candidate with probes | 19.561 | 19.217 | 20.001 | 31.011 | 19.781 |

The candidate suspended on its first poll 47,994 times in 48,000
operations. No operation waited for a predecessor. Every measured insert
had exactly one WAL acknowledgement in each instrumented build.
The median of the four mean intervals from the WAL sender to the
resumed adapter was 2.122 µs on the baseline and 2.117 µs on the
candidate. On the candidate, completing registered index work took
0.567 µs and returning from that completion to the caller of
`tail.finish()` took another 2.511 µs. The latter includes task completion,
notification and scheduling. It cannot explain the entire gap. Probe
boundaries overlap and the probe itself affects execution.

## Stop and follow-up

The Fast 1 KiB baseline identical control scored 0.8967 in the first
order. The candidate comparison for that cell and both Durable cells
remain unmeasured. Do not attribute the entire difference to Tokio or
replace the independent task with a future driven only by the caller.
An admitted operation must finish even if its caller stays alive and is
never polled again. Dropping a caller must not release a unique claim
while a write can still land.

For Task 2.17, separately measure the interval between enqueue and the
writer receiving the request, time spent applying the WAL callback, and
the return from the completing task on a stable host. Require matching
cardinality, identical controls in both orders, all four cells and the
existing cancellation, unpolled caller, uniqueness and crash tests before
proposing any change. The dedicated Linux qualification remains separate.
