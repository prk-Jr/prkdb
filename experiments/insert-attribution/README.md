# Attribution of the 204-byte allocation difference

The untimed study at 8f7d860 stopped because the JSON formatter candidate requested 204
more bytes than its control in one of nine cases (`multi`, during setup) and 204 fewer in
two others (`warm`, `plain`). Its observations and its zero-increase rule stay as they
are. This directory asks one question: does the formatter cause the difference?

## Hypothesis, written before any run

`InMemoryAdapter` keeps records in a `DashMap` whose hasher is seeded randomly per
process. The first key to reach a shard allocates that shard's smallest table: 4 buckets of
48 bytes (two `Vec<u8>`), 4 control bytes and 8 trailing group bytes on aarch64, 204 bytes
in one request. The number of tables is the number of distinct shards the keys reach, so
it varies between runs of one binary. The original study ran each cell once.

## Runs and what each can refute

1. **Same binary.** Run each unmodified fixture binary in many fresh processes. Refuted if
   the control alone never varies by 204 bytes and one request.
2. **Origin.** Record the call stack of every 204-byte request. Refuted if the requests
   come from anything but shard tables of the storage map.
3. **Matched seed.** Interpose the operating system's entropy call (`seed.c`) so the control
   and the candidate, both unmodified, hash alike. Check every seed with the original
   `check.py` rule: no increase, no tolerance. Refuted, and the hold stays, if any
   seed shows an increase.

Counts are requested bytes on one thread of a debug build. They say nothing about resident
memory, instructions or time.
