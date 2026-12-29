# Instructions for one indexed insert

A local diagnostic, **not the performance gate**. The gate runs paired gungraun
benchmarks on hosted x86-64. This runs Callgrind in an arm64 Debian container, so compare
the columns with each other and never with the gate's numbers or limits.

`run.sh CONTAINER NAME SOURCE_TAR [CASE...]` builds one version and prints the median of
nine fresh processes. The record has the gate's shape: an id, one indexed string and a
1 KiB byte field. `empty` cases leave the byte field empty.

## Results, 2026-12-29

| Case | main `c4605817` | phase-2 `1baf1cb` | candidate `11e9b2e` | index fixes | + serializer `6ff2928` |
|---|---:|---:|---:|---:|---:|
| First insert | 113,144 | 118,151 | 162,194 | 137,654 | **110,021** |
| First insert, empty | 32,501 | 42,868 | 89,736 | 65,196 | 65,037 |
| Second insert | 99,173 | 93,767 | 100,687 | 100,779 | 73,143 |
| Insert after 5,000 | 100,550 | 95,984 | 106,749 | 106,898 | 80,632 |
| Insert after 5,000, empty | 29,076 | 26,882 | 35,436 | 36,036 | 35,157 |

- Allocating index shards on first use removes about 24,500 instructions from a first
  insert. It does not change later inserts.
- The serializer removes about 27,600 with a 1 KiB byte field and nothing without one.
- Correct indexes still cost more than phase 2 when there is no byte field: about 22,000
  on the first insert and 8,000 to 9,000 on later ones. The serializer hides this in the
  gate's record shape. It does not remove it.

Two ideas were measured and dropped: boxing the first-use path (3,000 worse on a first
insert) and skipping the shard scan in `drain` before the first load (no change).

## Two mistakes in earlier runs

- Collection used to continue after the insert returned, so checks and teardown were
  counted. The measured process now exits right after the insert.
- One run reused another version's binary, because Cargo judged the extracted sources by
  their old modification times. The script now touches them. Every number above is from a
  forced rebuild.
