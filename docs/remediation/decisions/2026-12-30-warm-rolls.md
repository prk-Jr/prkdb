# Task 2.17 segment rotation during repeated inserts

Keep the existing WAL segment and sync policies. The eight archived
Fast 100 B traces from the [warm study](2026-12-30-warm-indexed-inserts.md)
contain long waits that recur at identical record IDs. In a separate
untimed validation, both 1baf1cb and 9f29d68 completed automatic segment
rotation at exactly IDs 2785, 5567, 8349 and 11128. The fixture uses
1 MiB test segments, 1,000 warm-up records and 12,000 serial inserts.
It checked event order, live postings, reopened postings, record contents
and the full key/value map. See the [reproduction instructions](../../../scripts/warm_trace/README.md).

## Offline accounting

The four intervals below sum to the time between starting a foreground
insert and returning to its caller. Submission ends when the adapter
records that enqueue returned. Remaining wait ends at the later of that
point and the WAL reply marker. Resume ends when the adapter observes
success. Finish includes cache and index work and the return to the
caller. In four candidate rows the reply marker preceded the end of
submission. Those rows retain their full elapsed time with zero remaining
wait. No row was discarded.

Mean nanoseconds per insert from the original Mac traces. The last column
is the contribution to remaining wait of the four matching IDs divided
by 12,000. It overlaps the wait column.

| Pair | Build | Submit | Remaining wait | Resume | Finish | Four IDs |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | Base | 1802 | 8668 | 2105 | 770 | 2102 |
| 1 | Candidate | 3060 | 10728 | 2098 | 3599 | 1977 |
| 2 | Base | 1904 | 9898 | 2459 | 905 | 2072 |
| 2 | Candidate | 3050 | 10419 | 2081 | 3590 | 1829 |
| 3 | Base | 1811 | 8763 | 2108 | 763 | 2160 |
| 3 | Candidate | 3120 | 10945 | 2136 | 3719 | 2061 |
| 4 | Base | 1822 | 8804 | 2137 | 729 | 2750 |
| 4 | Candidate | 4134 | 16257 | 4900 | 5639 | 2075 |

These four rows contributed less remaining wait on the candidate in
every pair. They cannot explain the increase in that interval. The
archived trace has no direct measurement of a rotation's duration.
It also cannot isolate periodic sync or scheduling delays on other rows.

The candidate spent an extra 2.685 to 4.910 µs on average after adapter
success across the four pairs. Focus the next controlled comparison on
cache refresh, registered completion and return to the caller. Preserve
independent completion for abandoned writes. The Fast 1 KiB stop stands.
No new timing, performance exception or qualification follows from this
analysis.
