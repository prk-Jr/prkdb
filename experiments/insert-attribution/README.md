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

## Results, 29 December 2026

Raw rows, binary hashes and stacks: `.agents/verification/wip-claude-107-index/attribution`.
Binaries were built by the unchanged `prepare.py` from 8f7d860.

1. **Same binary.** In 128 fresh processes per case, the 1baf1cb control alone varies in
   every case, by whole 204-byte requests (cold: 51, 52 or 53 requests). The original
   study's three differences are inside this spread.
2. **Origin.** All seven 204-byte requests of a `multi` process are the first insert into
   a shard table of `InMemoryAdapter`'s `DashMap<Vec<u8>, Vec<u8>>`, called from
   `InMemoryAdapter::put`.
3. **Matched seed, 1baf1cb.** Candidate minus control is zero for calls, bytes, lifetime
   bytes, live bytes and peak in all 9 cases and 128 seeds. `check.py` passes unmodified.
4. **Matched seed, KEY-02 (11e9b2e).** The first run did **not** pass: 14 of 1,152 rows
   differed, by 76, 524 or 568 bytes, in both directions. The control compared with itself
   differs the same way, so the seed control was incomplete: `foldhash` (KEY-02's index
   shards) seeds itself from ASLR addresses and the clock. **Amendment made after seeing
   that result:** pin `foldhash`'s shared seed in disposable copies of both variants. All
   9 cases and 128 seeds are then exactly zero.

**Conclusion.** The 204 bytes come from per-process hash seeds, not from the formatter. The
formatter changes no allocation in any case. A single run per cell cannot compare
allocations of code that uses randomly seeded sharded maps; compare matched seeds.

The study also shows what the within-revision check could not: KEY-02's cold insert makes
106 requests for 183,202 bytes, against 53 for 25,306 on 1baf1cb. That is a real cost of
KEY-02's first use of a collection, unrelated to the formatter.
