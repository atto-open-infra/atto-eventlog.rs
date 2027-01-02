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

## Several streams in one commit

`append_all` changes several streams of one `Journal`, or none of them. Use it for a
transfer between two accounts.

- **The caller owns all of them.** Each part has its own epoch and expected head. If one
  part is refused, nothing is stored, and `Error::Part` says which one and why.
- **One operation ID for the whole commit.** It belongs to the request and to exactly
  these streams, in any order. The same ID with another receiver is an
  `OperationConflict`, so a changed retry can never do half of the work.
- **To refuse a command for good,** give no part any events. A retry gets the same answer,
  even if the command would be possible by then.
- **Rollback is to do nothing.** Nobody sees a change before the commit, so there is
  nothing to undo. A change that is committed stays; to take it back, append new events.
- `resolve_all` looks up the outcome. `resolve` does not find these operations by their
  request and answers `OperationConflict`.
- **All streams must be in one file, or belong to one group of nodes.** There,
  `command::append_all` is a single entry of the log that every `Replica` runs, so it
  needs no prepare step. It must fit in one command, and all its streams must belong to
  one tenant. Every node needs level 5 first. For streams in different files or groups,
  see the next section.

The rows are the same as after one `append` for each stream, so every program that reads
journals can read them.

## Streams in different files or groups

They cannot commit at the same moment. So all but one promise first, and then that one
decides for all. It is the home of the transaction, for example the account that pays.

1. Each other stream runs `prepare`. That stores its events, receipt and effects, but
   nobody sees them yet. It also stores where the home is.
2. The home decides: `append` commits, and `cancel` cancels.
3. Each other stream follows, with `commit_prepared` or `cancel`.

- **The receipt of the home is the decision.** Receipts are permanent, so the first
  decision holds, whoever made it. The other one is an `OperationConflict` from then on.
  There is no separate coordinator that could be lost.
- **A promise binds.** From `prepare` on, the stream takes no other command and answers
  `Reserved`. Programs that do not know this cannot add events either. The stream must not decide alone, however
  long it waits.
- **Anyone can end the wait.** A new owner asks `in_doubt` before its first command, and
  then the home for its `decision`. If there is none, it takes the home and runs `cancel`
  there. Either that works, or the home has just committed.
- **Without an answer, the home has not said no.** If its `append` ends in an error, also
  when the group has no disk space left (`Full`), look at `decision`, or settle it with
  `cancel` at the home. Only then tell the others.
- **Nobody waits for a lock.** If a stream is `Reserved`, cancel the transaction and try
  again with a new operation ID. Two transfers in opposite directions cannot block each
  other for good.
- **Every step can be repeated,** in any order and by any owner, and gives the same answer.
  A `prepare` that arrives after the end changes nothing.
- **Commit at the home only after every other stream has promised.** The journal of the
  home cannot check that.
- **Not at the same moment.** For a short time the home shows its change and the others do
  not. They know it: they have a promise in doubt.
- **All streams use the same operation ID and request.** The home takes part with one
  stream and `append`. An `append_all` has another digest.
- **Do not restore only one of the groups.** What it decided after its backup is lost,
  while the others have followed it.

A `Replica` runs the same steps as commands. Every node needs level 6 first. The table
`prepared` has one row for each stream that waits. A decision needs no table.

**Before the first transaction between two groups,** run `cancel` once in each of them, for an
operation that does not exist, while all nodes are up. The first command of this level needs
an answer from every node, and `cancel` at the home is one. If a node of the home's group is
away at that moment, the others wait for the decision until it is back. After the first
command, a majority is enough.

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
| Streams in one `append_all` | 64. The limits above hold for all its parts together |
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
| `tests/several.rs` | Transfers between accounts: refusals, retries, threads that race for them, random calls compared with a model, and 20 kills |
| `tests/prepared.rs` | The steps between files that share nothing: the first decision holds, a promise binds, damage is noticed, programs vanish at every step while others finish their work, and 20 kills |
| `tests/backup.rs` | A restored replica has everything except the owners. Damaged or shortened backups are refused |
| `tests/pieces.rs` | Compressed commands read the same as before from every position, and damaged ones are refused. Shrinking a file keeps all of it |
| `tests/replica.rs` | Copies fed the same commands agree, and catch up fully or not at all |
| [`integration/bank`](../integration/bank/README.md) | A bank account in compiled Atto, on one host and on five nodes |
| [`raft`](../raft/README.md) | Lost messages, crashes and simulated power losses with replicas in one process, also while they are replaced |
| [`net`](../net/README.md) | Processes over TLS, killed, frozen, cut off and replaced |

## Local durable actor profile

See [the actor mailbox contract](ACTOR.md) for the separate file format, ownership handoff, sender limits and receipt retirement.
