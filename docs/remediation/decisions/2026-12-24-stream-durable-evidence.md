# Stream Durable diagnostic evidence, 24 December 2026

## Scope

Local successor to package 51380ad4a17f1b8d211e433a17480a9c0fcc5e3f.
The performance hold stands. Run 51520639255 stopped on call 18 of 32.
Its 17 completed rows cannot qualify the comparison. Preserve the archive
unchanged.

## Decision

For scheduler and syscall captures, preserve the helper's complete JSON
envelope once as `decode-proof.json.gz`. The adjacent `decode-proof.json`
is now a version 1 receipt. It identifies the payload by basename and
records both lengths and SHA-256 digests. Canonical text, trace quality,
raw capture, input verification and all other validation remain in place.

Validate the envelope first. Match stdout against the deterministic JSON
serialization of that validated object. Compress to an exclusive file,
then verify exactly one complete gzip member in bounded chunks against
that same digest and length. Reject trailing data, truncation, expansion
beyond the declared length and lengths beyond the 256 MiB protocol cap.
Keep stdout through the final artifact budget and deadline checks.
On failure keep the original and clean up newly created artifacts.
All staging files count toward the existing 2 GiB rendered budget.
Raw aggregate remains 1 GiB. No recording, schedule or timeout changes.

For offline review verify the inventory first, then match the compressed
bytes against `gzip_bytes` and `gzip_sha256`. Use `verify_gzip` with
`bytes` and `sha256` before reading the envelope on immutable evidence.
The recovered bytes are the original helper stdout.

After a finalization failure, discard any stale inventory, write the
inconclusive result and inventory that final result. Check total size
again without rewriting the inventoried evidence. An overage still fails.
If inventory generation itself fails, remove the partial inventory and
record the error. An incomplete prefix cannot qualify.

## Capacity estimate

The archived prefix retained 2,236,919,934 rendered bytes, exceeding its
limit by 89,436,286. Nine copies of helper stdout accounted for
830,265,094 duplicate bytes. All ten retained helper outputs, including
the interrupted call, round-tripped through gzip level 6 and bounded
verification against their original lengths and SHA-256 digests.

Projecting the largest observed values across 16 traced and 16 untraced
calls gives 1,299,813,210 rendered bytes. Each pair allows 55,552,433
other traced bytes, 25,593,624 compressed bytes, a 1,024-byte receipt
and 66,656 untraced bytes. The estimate adds twice the observed 196,709
shared bytes. Staging one more stdout of 95,609,577 bytes brings the
estimate to 1,395,422,787 bytes. Projected raw usage is 614,148,448 bytes.
These estimates depend on the observed workload and host. Only a separately
authorized complete schedule and independent verification can establish fit.
