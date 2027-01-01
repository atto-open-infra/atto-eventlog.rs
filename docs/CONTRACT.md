# Journal contract

The journal stores the ordered domain events of many streams in one SQLite
file. It is the *Local* profile of the journal in
[std.distributed v1](https://github.com/atto-lang/atto-spec/pull/1221), and it
follows [event-sourced actors v1](https://github.com/atto-lang/atto-spec/blob/main/architecture/event-sourced-actors-v1.md).

## Rules

- **One owner.** `fence` installs an epoch. Every append, lookup and dispatch
  checks it inside its own transaction. A replaced owner gets `StaleEpoch`,
  even for an exact retry.
- **Fence, then read.** A new owner calls `fence` first. After it returns, no
  older owner can append, so the events read next are complete.
- **All or nothing.** Events, receipt, outbox entries and the new head commit
  in one transaction.
- **One meaning per operation ID.** An exact retry returns the first receipt
  and writes nothing. The same ID with a different request is
  `OperationConflict`. IDs belong to one stream and are kept forever.
- **Refusals are recorded too.** An append may hold no events, so a command
  that was refused gets the same answer when retried.
- **Decisions are against a known head.** `append` takes the head the decision
  used and refuses if it moved.
- **A snapshot is only a shortcut.** `save_snapshot` keeps the latest state that
  the owner gives for the stream's head. It adds no event and removes none.
  `snapshot` returns it only if it still belongs to the event it names. Otherwise,
  or if the reader does not know its `schema`, read all events.
- **Nobody guesses.** A replica that cannot read a committed command stops, and goes
  on after an update. `command::level` numbers the kinds of commands, and
  `Replica::level` is the highest one in the history. A program that is too old
  for it does not open the file.
- **A stale replica must reopen.** Before extending or packing history, the
  writer checks the group, applied index and digest inside its SQLite write
  transaction. A mismatch returns `HistoryMismatch`. Empty Raft entries
  advance the index even when the digest stays the same.
- **A backup is the ordered commands of a `Replica`.** `backup::restore` runs them
  again and checks the digest. The new group goes on at a log index far above the old
  one, and its first command takes every stream from its owner. So no epoch from
  before is valid, and none is issued twice. What came after the backup is lost.
- **Damaged history stops.** `read` checks sequence numbers, the digest chain
  and the recorded head. It returns `CorruptHistory` and no events.

## After an unknown outcome

`OutcomeUnknown` means commit was requested and its result is not known. Call
`resolve` with the same operation ID and request. `None` means it is not
committed and nothing was in progress. Submit it again under the **same** ID.

## Limits

| Item | Limit |
|---|---|
| Events, or outbox entries, in one append | 256 |
| One event, outbox entry, request, receipt or snapshot | 64 KiB |
| One append in total | 1 MiB |
| Operation ID | 128 bytes |
| One read | 1,024 events |

## Not provided

- **No consensus or replication in `Journal`.** One host and one local disk. The
  caller brings the epoch, and must never give one epoch to two owners. `Replica`
  runs the same rules from a consensus log; see [`raft`](../raft/README.md), and
  [`net`](../net/README.md) for separate processes, and how to replace one.
- **No authentication in `Journal`.** The host must check the tenant before building a
  `StreamId`. An epoch is not a credential.
- **No protection against restoring an old copy of the file.** The digest chain
  detects edits, not a rollback of everything. Use `backup::restore` instead.
- **No compaction or schema upgrades.** Receipts and events grow without limit.
  `Replica::pack` compresses old commands, each time only after it has read them back
  and checked them against the digest. All reads stay the same. The file's format
  number goes from 2 to 3 then. `Replica::shrink` also gives the free space back. That of a plain `Journal` is 1 and stays 1.
- **No check that a snapshot is right.** The journal cannot know what the events
  mean. An owner that starts from a snapshot also does not see damage to earlier
  events. Reading from the start does.
- **No exactly-once effects.** Outbox delivery can repeat.
- **No real power-loss test.** The tests kill processes. Those in `raft` also
  throw away everything that SQLite did not flush.

## Tests

| File | Covers |
|---|---|
| `tests/contract.rs` | Each rule above, with its refusal |
| `tests/crash.rs` | Kills a writer process eight times, then checks every acknowledged append |
| `tests/model.rs` | Random calls compared with an in-memory model |
| `tests/backup.rs` | A restored replica has everything except the owners. Damaged or shortened backups are refused |
| `tests/pieces.rs` | Compressed commands read the same as before from every position, and damaged ones are refused. Shrinking a file keeps all of it |
| `tests/replica.rs` | Copies fed the same commands agree, and catch up fully or not at all |
| [`integration/bank`](../integration/bank/README.md) | A bank account in compiled Atto, on one host and on five nodes |
| [`raft`](../raft/README.md) | Lost messages, crashes and simulated power losses with replicas in one process, also while they are replaced |
| [`net`](../net/README.md) | Processes over TLS, killed, frozen, cut off and replaced |
