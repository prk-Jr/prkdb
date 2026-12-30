# Task 2.17 allocation requests and code size

Keep the [caller-side completion change](2026-12-31-index-return.md) isolated
pending Linux qualification. This [untimed check](../../../scripts/warm_trace/README.md#untimed-task-allocation-and-linked-code-check)
compares it with 9f29d68 using Rust 1.100.0 on arm64 macOS.

## Allocation requests

Each build ran all combinations of Fast and Durable, 100 and 1,024 bytes,
and subscriber absent or present. Each fresh store received 1,000 warm-up
inserts and 64 distinct foreground inserts. Every counted insert suspended,
and every spawn made one allocation request. All four mode and size
combinations produced the same per-insert counts.

| Scoped allocation | Baseline | Trial without subscriber | Trial with subscriber |
| --- | ---: | ---: | ---: |
| Boxed completion future | 720 B | 720 B | 720 B |
| Tokio spawn | 384 B | 256 B | 384 B |
| Total requested across these two calls | 1,104 B | 976 B | 1,104 B |

The trial requested 128 fewer bytes per eligible task, saving 32,768 bytes
across the 256 unobserved foreground inserts. Allocation call counts were
unchanged. These values describe requested layouts. Neither allocator
size classes nor process memory nor latency can be inferred from them.

## Linked machine code

The uninstrumented test executable's Mach-O `__text` section grew from
3,436,200 to 3,452,200 bytes, an increase of 16,000 bytes (0.47%). This
is specific to this workload and compiler. Other executables may differ.
The restored baseline reproduced the
original executable byte for byte.

All five binaries passed all eight cells, including subscriber payload
checks where applicable, live index lookups, flush, full map equality
after reopen, JSON bytes, primary reads and reloaded index lookups.
The noisy Fast 1 KiB timing stop stands. The independent completion task
still runs. Faster wall time and Linux instruction counts remain unproven.
