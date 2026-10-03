# Acknowledged-state RMW Implementation Plan

> **For agentic workers:** Use superpowers:executing-plans to implement the approved design inline with checkpoints. Root owns tracking documents and review coordination.

**Goal:** Ensure every RMW callback and exact existence result uses settled canonical storage, with independent-key progress and bounded recovery.

**Architecture:** Install RAII key reservations atomically under the existing key shard locks, while holding shared asynchronous namespace gates. Bulk selection owns the exclusive namespace gate before the collection write mutex, drains registered predecessors, and reads canonical storage. All dependent waits observe quarantine after one failed bounded barrier attempt; blind writes retain admission ordering and group commit.

**Tech Stack:** Rust 1.98.1, Tokio owned RwLock/Mutex guards and Notify, parking_lot shard locks, nextest, Criterion.

## Scope and ownership

Modify `crates/prkdb/src/index_maintenance.rs` (reservations, all-key registration check, canonical existence fence, quarantine), `crates/prkdb/src/indexed_storage.rs` (key/bulk input, immutable identity, subscriber eligibility snapshot), `crates/prkdb/src/storage/wal_adapter.rs` (existing configured barrier deadline), and `crates/prkdb-types/src/storage.rs` (bounded settlement contract). Tests belong in `crates/prkdb/tests/indexed_db_tests.rs` and the adapter's existing unit tests. This new plan records approved implementation details; root owns ledger/spec/shared task plan updates.

## Steps

- [x] Reproduce `an_update_does_not_read_bytes_from_a_refused_pending_put` RED with `cargo nextest run -p prkdb --test indexed_db_tests -E 'test(an_update_does_not_read_bytes_from_a_refused_pending_put)'`.
- [x] Add deterministic gated tests before source changes: older pending count plus latest refusal, independent-key update, concurrent same-key callbacks, transaction no partial registration, canonical bulk input, cancellation/panic cleanup, immutable single/bulk IDs, canonical indexed/unindexed upsert counts, subscribed deletion events, uncertain late landing, and one failed barrier quarantine waking key/bulk/query waits.
- [x] Run focused new tests RED; record exact behavioral failures. Existing already-supported invariants may pass and remain regression checks.
- [x] Add `KeyShard.reservations` and RAII key hold with shared namespace gate. Reserve the complete key set under sorted shard locks before waiting on pending counts. Reservations identify their exact keys and release on drop, including cancellation/panic.
- [x] Separate bulk Exclusive from key hold. Bulk acquires namespace write guard before collection write guard, sets exclusive under metadata with RAII ownership, drains predecessors, reloads derived state if needed, then permits canonical scan. Never upgrade shared namespace gate for recovery.
- [x] Make commit check every collection/key reservation before claims or registration. Exact existence requests acquire all affected key holds before storage reads. Commit accepts its exact owned hold and refuses bypass of unrelated keys/bulk fences. Construct detached tail before first post-registration await.
- [x] Replace single and bulk speculative overlays with canonical reads. Validate encoded IDs after each callback, before submitting any bulk frame. Capture subscriber eligibility before choosing exact delete existence, and use only that snapshot to emit effects.
- [x] Replace settle retry loop with one barrier call. On error, retain unresolved pending/claims and quarantine every affected collection. Propagate wake/refusal through pending drain, reservation/gate waits, reload, registration, and index-query loops; preserve original WriteNotConfirmed.
- [x] Add deterministic WAL stalled writer deadline test RED, then enforce `inner.bounds.client_bound` around raw `wal.sync().await`. Document asynchronous overriding adapters must bound settlement. No public flush/sync behavior change.
- [ ] Run focused GREEN, fmt and clippy. Root coordinates quiet Criterion baseline/current comparison against `be28e423b6d847e97b6dcff2eccef68fb4a40255`, retaining Fast >=95%, Durable >=97% gates and same-key/independent-key p99/p99.9.
- [ ] Commit implementation only with plan conventional message and measured perf body, updating `.agents/handoff/wip-2.17.md` each commit. Do not commit shared tracking edits from root.
- [x] Run full workspace nextest, doctests, remediation check/render check, both 200-seed blocking modes, single-WAL script and full pre-push script. Report counts and failures, remaining Linux instruction/gate requirements, independent review, allocations/state cost and any scope deviation. Do not push or merge.

## Root cause evidence

Existing Exclusive reads mutable Pending.data before outcomes complete; submission order cannot make a refused predecessor valid input. Pending.count already tracks all predecessor terminal bookkeeping, so key reservations fence new registration while waiting for that count. Existing settle retries forever and raw WAL barrier sync has no deadline; bounded settlement plus quarantine is required to avoid leaked dependent waits.

## Independent review acceptance details

Exact conventional implementation commit: `fix: fence indexed read-modify-write on acknowledged key outcomes` (Criterion delta names, baseline SHA and Durable/Fast modes in body). Root performs tracking update separately.

The following tests are separate named fixtures/assertions, not a combined acceptance claim:

- `acknowledged_rmw::cancellation_before_callback_releases_key_reservation_without_invoking_callback`: poll canonical input gate, drop future, assert zero callbacks, then successful same-key update.
- `acknowledged_rmw::cancellation_after_registration_completes_detached_index_bookkeeping`: gate acknowledgement after callback/registration, drop future, start successor, release acknowledgement, assert both field changes and final/old index membership.
- `acknowledged_rmw::callback_panic_releases_reservation_for_a_successful_same_key_update`: catch panic then successfully update same key and assert canonical final bytes.
- `acknowledged_rmw::same_key_callbacks_observe_each_others_acknowledged_changes`: gate first input, poll both updates, assert zero callbacks before release, then both changes survive and exactly two calls occur.
- `storage::wal_adapter::tests::a_settlement_barrier_uses_the_configured_client_deadline`: real stalled writer returns original WriteNotConfirmed; invoke one barrier with the configured bound; require typed unsettled WriteNotConfirmed before outer assertion bound. No configured timeout widened.
- `acknowledged_rmw::quarantine_wakes_already_sleeping_key_reservation_and_namespace_waiters`: gate uncertain acknowledgement while collection is loaded; poll key outcome, competing reservation and namespace-exclusive waiters BEFORE uncertainty; then unload, poll query/reload, fail exactly one barrier; require all Internal/reopen errors, zero callbacks and zero dependent submissions.
- `acknowledged_rmw::quarantine_wakes_key_bulk_query_and_registration_waiters`: poll all waits after unload and before barrier failure, asserting zero callbacks/submissions and one settlement attempt.

Run expanded cases with `cargo nextest run -p prkdb --test indexed_db_tests -E 'test(acknowledged_rmw)' --no-fail-fast`; tests that already cover supported cleanup behavior may pass on baseline and are retained as invariant checks. Expected missing-behavior tests fail before fix. Never await blocked independent operations without a deterministic Ready assertion or outer liveness assertion.

Registration review checkpoint: inspect complete collection/key reservation checks before ANY unique check/claim or pending registration. Lock-order checkpoint: namespace-exclusive gate precedes bulk write mutex; shard/meta guards are confined to non-await lexical blocks. Recovery never upgrades a held shared namespace gate.

## Additional source-verification acceptance

- `acknowledged_rmw::timestamped_upsert_waits_refused_predecessor_before_choosing_timestamps` and `acknowledged_rmw::timestamped_upsert_uses_actual_late_landing_for_timestamp_choice` assert timestamp hooks run zero times while input is unsettled, once after readiness, and select init versus touch from canonical existence. Timestamped upsert carries the same key hold through final registration rather than recursively reacquiring it.
- `acknowledged_rmw::quarantine_refuses_a_registered_successor_waiting_for_submission_order` proves an already registered successor that has never called submit wakes on quarantine, releases only its own definite-unsubmitted claims, and submits no write. Once submit is called, existing acknowledgement/uncertain bookkeeping preserves the original operation's outcome instead of claiming no submission.
- `storage::wal_adapter::tests::terminal_wal_barrier_settlement_prevents_any_later_publication` retains the existing terminal Poisoned/Closed barrier settlement policy: terminal poison prevents late publication, canonical bytes remain original, and later attempts cannot publish even after clearing the injected append fault. Quarantine applies failed/unconfirmed settlement, not an invented health policy.

No general storage-read timeout is added. Canonical reads/scans/reloads select against quarantine notification so already-waiting dependencies wake promptly when bounded settlement fails.

## Verification checkpoint

Initial known RMW regression RED: 1 failed. Initial new acceptance RED: 8 failed, 1 supported invariant passed. Configured real-WAL deadline RED: outer Elapsed. Expanded draft acceptance before timestamp/tail fixes: 18 passed, 3 expected failures. After fixes, focused library/indexed/key/tripwire suite: 366 passed, 1 unrelated sandbox-denied port bind; all 21 new acceptance tests and both real-WAL regressions passed. Workspace all-target Clippy passed. An earlier full pre-push run passed 1376 workspace tests and doctests, then stopped at a review-in-flight harness compilation error. This is not final-snapshot verification. No complete final gate or performance claim exists yet.

Performance harness source is preserved outside the repository at /private/tmp/prkdb-index-perf-artifact/indexed_rmw_perf.rs. Identical temporary example copies in baseline/current worktrees permit compiling against each exact implementation, and will be removed before reporting. This is a performance-artifact scope extension, not a production feature. Baseline checkout is detached at be28e423b6d847e97b6dcff2eccef68fb4a40255 under /private/tmp/prkdb-index-perf-be28 with its own target directory. It measures matched 1/8/32-writer blind inserts and 8-writer same/independent-key RMW in both explicit modes, validates preserved RMW counts, and reports per-cell throughput plus p50/p99/p99.9 across three repetitions. Tracked Criterion query_bench remains required separately.

## Typed read review acceptance

Root approved quarantine interruption for dependent typed reads, queries, scans, aggregations and joins. Three deterministic tests were added and observed RED before wrapping get/count/scan_collection: `a_typed_get_already_waiting_in_storage_wakes_on_quarantine`, `a_typed_count_already_waiting_in_storage_wakes_on_quarantine`, and `a_scan_query_already_waiting_in_storage_wakes_on_quarantine`. The remaining direct typed record fetches have separate fixtures: `a_typed_exists_already_waiting_in_storage_wakes_on_quarantine`, `a_compound_query_already_waiting_in_storage_wakes_on_quarantine`, and `a_text_search_already_waiting_in_storage_wakes_on_quarantine`. These reads use the registry CollectionIndex without loading field indexes or imposing general read deadlines. Text and compound lookup semantics are preserved.

The performance harness keeps the production mimalloc allocator. Custom allocation instrumentation was removed after its duplicate-global-allocator compilation failure; no timing results were produced by that failed build. Allocation counts are unavailable in the existing release mimalloc configuration, so allocation/state reporting must explicitly distinguish structural costs from measured quantities.

## Final multi-collection review acceptance

`a_multicollection_transaction_waiting_on_b_wakes_when_a_quarantines` reproduced an outer liveness failure before the fix: transaction registration blocked on B ignored quarantine in target A. `quarantine_during_canonical_input_reports_zero_callback_execution` reproduced missing phase-specific diagnostics while proving the callback count remained zero. The fix selects quarantine of all target indexes around every pre-registration reserve, canonical existence read, reservation wait, slow mutex acquisition and reload. Single-group waits delegate directly to the existing healthy_wait, and the ordinary blind registration path allocates no new observer. Both witnesses and the full focused set passed, 32/32, followed by fresh workspace all-target Clippy. Final release binaries are being rebuilt after these source changes.

Root approved separate allocation-only instrumentation that delegates to the same production mimalloc allocator, restores sources exactly afterward, and never supplies timed results. This permits measured request counts and requested Rust heap state costs without changing the production allocator or claiming unavailable native allocator counters.

## Performance optimization checkpoint

The first complete globally quiet matched pair is preserved in /private/tmp/prkdb-index-perf-artifact. Fast single-writer throughput retained 92.631859%, failing the unchanged 95% floor; Fast eight writers retained 95.786437%, Fast 32 writers retained 214.665064%, and all three Durable blind-write cells exceeded the unchanged 97% floor. Exact be28 lost concurrent same-key mutations in all six same-key cells; these are invalid acceptance comparisons and are reported with attempted/successful/None/errors and expected/observed mutation counts. All current cells passed validation. Original partial harness failure and later complete outcome-recording results remain preserved.

InMemory Criterion insert time regressed 51–78% for single inserts, including construction and first load. Untimed delegated-mimalloc probes measured cold InMemory 78→144 allocation requests and 125103→416368 requested bytes, plus warm blind 15.355→18.705 requests per operation. These are measured allocations rather than instruction counts. CPU samples and static analysis identified duplicate pristine shard initialization and an unused speculative Bytes handle. Root approved three optimizations within the existing architecture: pending presence bool, byte-identical reuse of consumed serializer scalar buffers, and a pristine empty-load shortcut. The shortcut requires indexed definitions, empty acknowledged records, unset fields and never-published metadata, with the existing locked quarantine check. Established-field reloads always clear all derived state, including empty recovery. No admission, reservation, or callback policy changes.

Four separate invariants were added and passed before these changes: consumed_scalar_buffers_preserve_every_existing_index_encoding_byte; an_empty_reload_after_prior_data_clears_postings_records_and_range_results; a_pristine_empty_install_cannot_resurrect_quarantined_metadata; and acknowledged_rmw::a_settled_empty_recovery_removes_prior_unique_and_range_postings. This is invariant support before a performance optimization, not an invented functional RED claim. After optimization, the focused suite passed 380 tests; one unrelated localhost bind was sandbox-denied and passed separately with escalation. Independent optimized-source review, fresh paired performance and the final complete gate remain required before committing or reporting readiness.

### Retained-capacity correction

The optimized-1 untimed probe reduced cold InMemory requested bytes 416368→283111 and peak Rust heap 408936→278985, but warm insertion retained 362461 bytes versus 354961 before optimization across 200 operations. Root required fixing serializer capacity retention before spending a new timed window. scalar_index_values_do_not_retain_oversized_serializer_scratch_buffers reproduced RED with a 1 MiB retained numeric buffer versus the nine encoded bytes. Integer/floating encoding now uses the existing right-sized encoder; plain string ownership reuse requires capacity equal to its final encoded length, and mismatch still uses the existing direct borrowed fast encoding. consumed_scalar_buffers_preserve_malformed_input_behavior verifies identical malformed fast-scalar acceptance, errors and existing lone-quote panic for both reuse and mismatch capacities. Five unit invariants passed after correction; all artifacts before correction remain untimed evidence. The source is under independent re-review and the final complete pre-push gate is running.

### Final source gate

Independent capacity-corrected source review approved index_maintenance.rs SHA256 37fb5f8faed3069f869503cb09071208cafce92771f6c0b0eefc45b554e3f71c. Full scripts/pre-push-check.sh completed with localhost escalation and the two-job cap: 1392 workspace tests passed, with 10 existing skips; 69 doctests passed, with 14 existing ignored; Durable and Fast each passed 200 seeds and 68256 checks. Formatting, workspace all-target Clippy, WAL rule self-test, floor assertions, single-WAL, remediation check/render, repo status, 36 README examples and documentation claims all passed. /tmp/prkdb-perkey-final-pre-push.log preserves the complete output. Temporary benchmark source instrumentation must be restored exactly, and reviewed production fingerprints must remain unchanged, before treating this as final source verification. Fresh measured performance and Linux-only gates remain separate and outstanding.

## Warm WAL performance optimization

After the reviewed implementation checkpoint, static source review identified avoidable singleton cache grouping allocations. Two new invariants passed before the change: single_op_cache_refresh_keeps_lsn_lru_and_delete_semantics and single_op_submission_refreshes_cache_only_after_acknowledgement. The one-op branch uses existing cache.put/remove with the same shard/LRU behavior, strictly after acknowledgement while the transaction barrier guard remains held; the multi-op path is unchanged. Four focused cache/metrics/ack tests passed. The saved CPU profiles are InMemory samples and do not directly attribute Fast WAL cache cost.

Root approved an explicit payload ownership policy after auditing all consumers. Only WriteOp construction and Committed.data event emission consume Prepared payload bytes; other callers use existence/counts. PayloadRetention::Retain preserves bytes for the captured pre-admission subscriber snapshot; Transfer moves unique Bytes into storage operations. Committed WriteKind independently represents Put versus Delete, so absent retained payload never represents deletion. Keys, index values, all-target reservations, registration, uncertainty and cancellation bookkeeping remain unchanged. Six separate tests cover unsubscribed mixed/bulk payload transfer; subscribed full event payloads; both subscriber eligibility snapshot races; cancellation before actual submission; cancellation after submission with both subscriber modes; and uncertain mixed put/delete settlement. Independent policy review and a fresh full gate are required before timing.

Task 2.19 follow-up: durable outbox must retain or consume record payload independently of live subscriber count. Destination: Task 2.19. Acceptance: durable_outbox_retains_payload_without_live_subscribers. Status: open. Current retention selection is only for ephemeral change events and must not become the durable outbox policy.

### Warm WAL optimization verification checkpoint

The six ownership fixtures reproduced five expected failures and one supported subscriber invariant before the policy fix; the initial fixture compiler borrow error was corrected before claiming behavioral RED. After the explicit retention policy, 39 acknowledged RMW/regression tests passed. Independent review approved the singleton cache and ownership source hashes with no findings. A fresh complete pre-push passed 1400 workspace tests, 69 doctests and both 200-seed/68256-check modes, plus every formatting/Clippy/WAL/tracking/document check. /tmp/prkdb-perkey-ownership-final-pre-push.log preserves exact output. This does not accept performance: the original Fast single-writer failure remains preserved, and fresh full paired measurements remain pending.
