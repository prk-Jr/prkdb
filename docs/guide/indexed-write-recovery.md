# Indexed write recovery

An indexed write can fail before admission or lose confirmation after admission. These outcomes require different handling.

`WriteBackpressure` means admission failed without writing. A terminal pre-admission `WriteAbandoned` refusal also does not submit that write. `WriteNotConfirmed` means the result remains unknown: the write may have landed or may land later. Retain the original error and reconcile the stored result before retrying a mutation whose effect could be duplicated.

After an uncertain outcome, indexed storage makes one settlement attempt. With `WalStorageAdapter`, its barrier waits for the WAL writer to process every request queued before the barrier, using the configured `client_bound` derived from `max_flush_ms`. The acknowledgement wait and this subsequent settlement attempt each have that bound. If both time out, they consume approximately two `client_bound` intervals. Admission, waits for predecessors and scheduler delays are additional; this is not a two-interval end-to-end latency guarantee. Custom asynchronous adapters must also bound their settlement barrier.

If settlement succeeds, indexed storage reloads acknowledged storage before a dependent operation uses it. If settlement fails, the affected collections are quarantined. Their unresolved writes and uniqueness claims remain fenced; dependent reads, index queries, callbacks and writes return an `Internal` error naming the collection and asking for a reopen. A later WAL acknowledgement does not automatically clear quarantine. Other healthy collections can continue using the database.

Stop using the quarantined collection and investigate the reported storage or writer failure. Resolve the underlying failure, close the database's handles and reopen it so recovery establishes its acknowledged contents and rebuilds its indexes. If the writer cannot shut down, process restart may be necessary. Reconcile the uncertain write against recovered storage before resuming dependent mutations. Reopening follows the selected durability mode: a confirmed Durable write is persisted, while Fast acknowledgements can exceed `durable_lsn` and can be lost in a power failure. The Fast sync interval is a scheduling target; `durable_lsn` is the persistence guarantee.

This recovery contract does not claim that an unconfirmed write was rolled back. The deadline bounds waiting for confirmation and settlement; quarantine prevents uncertain state from becoming the input to another acknowledged mutation.
