# Replicated journal

Five copies of the [journal](../docs/CONTRACT.md), kept in step by the Raft
voter in [atto-consensus](https://github.com/atto-cluster/atto-consensus). A
command is committed once three nodes have it, so two can be lost.

## How it works

- Every write is a command in the Raft log. Each node runs committed commands
  in the same order against its own file, in one transaction with the log index.
- **Raft issues the epochs.** An owner's epoch is the log index of its
  `acquire` command, so no two owners get the same one.
- **Raft's log is not the history.** Raft drops old entries. The journal keeps
  every command and event.
- **A checkpoint holds a position and a digest, not data.** A node that is too
  far behind copies the missing commands from the leader and checks them against
  the digest.
- **It does that before Raft accepts the checkpoint.** Raft counts a node that
  accepted one as holding everything before it. Accepting first could lose
  committed events when only two nodes fail.

- **Only Raft's log waits for the disk.** The journal does not, because the log
  can replay what it lost. Before Raft drops entries, the journal is flushed.

## What the caller must do

- Update all five nodes before an owner saves its first snapshot. A node that does
  not know that command stops when it is committed.
- Authenticate peers. `step` trusts the sender ID.
- Reply to a caller only from `apply`, and match both index and term.
- Report every snapshot message with `snapshot_sent`, including lost ones.
- After any other error, drop the `Node` and open it again.
- Never delete or restore one of a node's two files without the other. A node
  whose journal is older than its Raft checkpoint refuses to open.

## Limits

- Five fixed voters, and 4,096 bytes per command. Both come from atto-consensus.
- Events are stored twice, as events and as commands. Nothing is ever removed.
- Reads on a node can be behind. A new owner reads after its own `acquire` is
  applied on that node, which puts all earlier events there.
- There is no network code here. See [`net`](../net/README.md). The tests here use
  real files and a simulated network, in one process.

## Tests

```sh
cargo test
ATTO_CHAOS_STEPS=20000 cargo test --test chaos
```

`tests/failures.rs` has one failure per test. `tests/chaos.rs` loses, repeats
and reorders messages, cuts the network and crashes nodes while owners compete.
Half of the crashes are power losses: a hook in SQLite records what was flushed,
and the test throws the rest away.
Raft picks its election delays at random, so a seed does not repeat exactly.

The build needs `protoc` 3.x. Linux and Intel Macs use a bundled copy. On Apple
silicon, put one first on `PATH`; the bundled Intel copy works through Rosetta:

```sh
cargo fetch && mkdir -p target/protoc && ln -sf \
  ~/.cargo/registry/src/*/protobuf-build-0.14.1/bin/protoc-osx-x86_64 target/protoc/protoc
PATH="$PWD/target/protoc:$PATH" cargo test
```
