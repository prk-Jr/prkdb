# Task 2.25. First access and allocation costs

This design permits no execution, publication or integration. Keep the original lookup paths from `a083c3fe780ddbccc397e74bf7d6820830641334`. Keep the six historical cases, the Phase 2 suite, the 5% instruction limit and all durability requirements. New experiments require separate approval.

## Evidence and scope

[Linux run 52138681382](https://github.com/prk-Jr/prkdb/actions/runs/52138681382) compared the historical fixture against `c4605817b04431ecbc29c00a37f50641f27546db`. With the normal controls, the WAL hit went from 1,955 to 2,511 instructions and the first indexed insert went from 86,964 to 98,508. The largest passing integer counts are 2,052 and 91,312. The gaps are 459 and 7,196. Call costs below include descendants and must never be added to their own children.

The local Durable candidate `25a78cb` removed the duplicate lookup from `16ad1a8`. It still cost 9.86% on an ordinary older key, 6.66% on a colliding older key and 6.13% on a miss. The InMemory catalog transition in `d05be48` removed the second-name lookup penalty seen in `c11249c`, but second registration cost 6.67% more and the first indexed insert cost 2.93% more. These comparisons used idle, back-to-back Criterion runs against a083c3f. Keep all four experiments frozen.

## WAL index registration

The head profile charges 511 instructions to the first Seize thread registration, including 425 in thread-local destructor registration. A separate 334-instruction map lookup validates what the cache can serve. Papaya 0.1.9 uses Seize 0.4.9. Its local guard takes the current thread's reservation. Its owned guard allocates a reservation and may still consult thread-local state for a thread ID. The 511 is an upper bound for eliminating this call alone. Only 52 instructions would remain for replacement work if all else stayed constant.

First qualify the explanation with a disposable diagnostic using identical fresh keys and values. Separate each thread's first hit after an acknowledged write by a different thread, a second hit on that reader, and the same operations with reader-thread turnover. Preserve cold profiles. Attribute instructions to guard acquisition, lookup, copying and guard destruction. Verify thread-local destructor counts and that retired objects drain after worker exit. Include teardown in a separate total. Never prime the measured thread in fixture setup.

Only if this identifies recoverable cost, compare a scoped Papaya owned guard with the existing local guard in a standalone map fixture. Keep the index read before the exact cache lookup, copy the location and release the guard before any await. Do not store a guard in the adapter, across requests or across an await. Check many short-lived workers as well as persistent readers with one and eight writers. Stop if the first lookup cannot save the gap or if repeated access, reclamation or contention worsens. A cheaper warm lookup cannot qualify the cold gate.

## Catalog allocation

The head profile attributes 2,642 instructions to insertion of the forward record, 584 to remembering the reverse mapping and 529 to the typed insertion. Even eliminating all three costs would leave 3,441 instructions. The type claim and the durable catalog operations are required. Keep registry ownership, name validation, mismatch warnings and counter, reverse and forward write order unchanged.

Collect allocation counts and bytes separately at construction, first registration, second registration, subsequent growth and drop. Match allocation stacks to the forward, reverse and typed maps, registry, encoded keys and underlying storage. Profile first insert on a new catalog, first insert on a reopened catalog, and the combined construction-through-drop cost. Compare namespaces with zero, one, two and 64 names. Count peak live bytes across many empty catalogs. Use disjoint stack attribution to identify at least 7,196 recoverable instructions before proposing production work.

DashMap 5.5.3 rounds nonzero capacity up across shards. A request for one slot can allocate one table per shard. Use capacity one on one map at a time only as a diagnostic control, retaining the default shard count and hasher. Reject a change that moves work into construction, grows unused catalogs, or slows the second insertion. If temporary allocations are material, propose removing redundant ownership copies in the allocating path only. Keep the original map lookups for every name. Stop if the evidence does not support enough savings.

## Evidence required before recommending either change

Keep the original five Durable cases and seven InMemory cases including collisions, misses and second registration. Measure setup and teardown separately and end to end. Check empty keys, delayed cache fills, same-frame put and delete, compaction, reopen, concurrent first claims, metadata-only reads, reverse lookup and typed adoption. Keep the Fast and Durable crash profiles, format fixtures and full pre-push checks. Preserve raw samples, command lines, binary hashes and all failures. Require clean controls and no material slowdown elsewhere. Never substitute local timings for Linux instruction evidence. Any production edit, live measurement or public run needs a separate decision.
