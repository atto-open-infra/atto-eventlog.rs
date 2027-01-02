# Local durable actor mailbox

The opt-in Rust API in `actor` stores a mailbox and its stream in one local
SQLite database. It uses file format `0x41544301`. Existing journals, Raft
replicas and backups retain their own formats and permanent receipt rules.
No conversion runs on open. A local mailbox cannot join the Raft protocol
or take ownership on a second machine by copying its file.

## Ownership

1. The trusted host verifies the tenant, stream, sender, incarnation and
   committed directory grant. Never accept a counter supplied by a client
   as a grant. Use `Actor::provision` once for a fresh stream. A replacement
   must use `take_over` with a strictly higher directory epoch. It cannot
   recreate a missing file. Even an ambiguous takeover requires a new grant.
2. The claim transaction installs the directory epoch and incarnation
   together with an incremented journal epoch. At commit, the old writer
   loses authority. A directory proposal alone cannot fence storage.
3. Build private state with `recover` or `recover_from`. Accept a snapshot
   only if the actor understands its schema and has restored the entire
   state. Otherwise replay the full event history. Discard partial state on
   error. Recovery checks the fence and head again before returning.
4. Publish the returned grant only with a directory compare-and-swap that
   still expects it. Serialize each actor's publications, even if computation
   is concurrent. Each write rechecks the journal epoch in its transaction.
   `checkpoint` accepts the current head only. Events remain available.

## Delivery

- Each authenticated sender has one outstanding call per stream. Session
  and number are positive. A new session starts at one and is strictly
  higher than the last. Within a session numbers are contiguous. The sender
  persists this identity and the canonical request, including protocol and
  operation type, before dispatch. Retries retain both across route changes.
- `admit` requires the grant for this attempt. Queued means the request
  survived a local commit. Pending means that call is already waiting.
  Replayed returns the first answer. Busy and Gap leave the lane unchanged.
  Retired is an expired answer with an unknown outcome. Never execute it again.
- Iterate `next_after` by sender and wrap to zero. There is no cross-sender
  FIFO. Compute in private, then call `complete` with that exact request,
  observed event head, events, reply and outbox. This single commit also
  marks the call complete. A refusal may have zero events. A timeout never
  implies rollback. On an unknown result, reconcile by admitting the same
  key and bytes at the current owner and rebuild state before more decisions.
- Deliver `pending` effects at least once. A receiver must deduplicate by
  stream, operation and position. Call `delivered` after confirmation.
  No local transaction can guarantee that an external action ran once.
- After durable caller acknowledgement and confirmation of every effect,
  `retire` drops request, receipt and confirmed effects together. A permanent
  sender watermark prevents an old key becoming new. The provisioned limit
  (1 to 1,024 senders) includes retired senders. Unknown senders beyond it
  get Busy. The per-item and per-batch journal limits still apply.
- `status` reports both epochs, head, sender capacity, queued calls,
  retained receipts and outstanding effects from a single read snapshot.
  It grants no ownership. Event history and database file size are unbounded.

Run `cargo test --locked --test actor`. The tests exercise real SQLite
transactions, independent writer processes, competing claims and forced
process death after admission and after commit before reply.
