# Task 2.17 Linux ARM64 check of index completion

The [caller-side trial](2026-12-31-index-return.md) reproduced its
[macOS allocation reduction](2026-12-31-index-return-cost.md) on Linux
ARM64. Keep the trial isolated pending latency and instruction qualification.

## Setup

The [allocation driver](../../../scripts/warm_trace/README.md#untimed-task-allocation-and-linked-code-check)
used Rust 1.100.0, target `aarch64-unknown-linux-gnu`, GNU binutils 2.44
and the Cargo bench profile in Docker Desktop. The image was
`rust:1.100.0-slim-trixie`, digest
`sha256:24516ae4487ab804e3db145c93f7240e58e225587ab9b7c62ea31a218727bf67`.
Source was 9f29d683a12133291bab530ac78f971bc35eef23 with the four trial
patches from 5a54b8a. The uninstrumented index and library sources matched
the earlier Mac trial byte for byte.

Each build exercised both Fast and Durable writes, 100 B and 1 KiB data
fields, with and without a subscriber. Each cell used 1,000 warm-up inserts
and 64 foreground inserts. All 40 cells passed live lookup, event delivery
where applicable, byte and reopen checks. All 1,024 foreground inserts in
the two builds with allocation counters suspended and spawned a task.

## Results

| Requested bytes per foreground write | Base | Trial, no subscriber | Trial, subscriber |
| --- | ---: | ---: | ---: |
| Boxing the completion future | 720 | 720 | 720 |
| Starting the Tokio task | 384 | 256 | 384 |
| Both calls | 1,104 | 976 | 1,104 |

Each scope made one allocation request per write. The trial saved 128
requested bytes per eligible write. The allocator may round the requests.
These counters exclude the rest of the write and other threads.

The Linux test executable's ELF `.text` grew from 3,213,740 to 3,229,708
bytes, an increase of 15,968 bytes (0.50%). The final restored baseline
matched the first executable byte for byte. The SHA-256 digests were
`61e80d0f539dd3fdcde021c65e0098beaf2dd6f26f3d12caf805442ff8d4c31c`
for both baselines and
`47906662c758bd54f31d3e1c99a718ee4c13e42c0ae3b1a3c3a0edc0d0d4e447`
for the uninstrumented trial.

Docker cannot establish the dedicated-host latency controls. The linked
section size also cannot establish instruction counts. The Fast 1 KiB
timing stop, Linux instruction limits and dedicated-host requirements
remain in effect.

## Linux correctness checks

With the original benchmark restored and allocator counters removed,
the trial passed four completion regressions, 147 index integration
tests across six binaries and four storage compatibility tests. The
raw, typed and index crash harnesses completed 200, 1,000 and 1,000
seeds respectively in each durability mode, totaling 5,679,695 checks.
This evidence covers the disposable candidate only.
