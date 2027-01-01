# Replicated journal

Copies of the [journal](../docs/CONTRACT.md), kept in step by the Raft
voter in [atto-consensus](https://github.com/atto-cluster/atto-consensus). A
command is committed once most nodes have it. A group starts with five, so two can
be lost.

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

- **The journal says who should be in the group.** The leader brings Raft's voters in
  line with it, one logged step at a time. A new node gets the whole history before
  it votes.

## What the caller must do

- Before proposing a command whose `command::level` is above `Replica::level`, make
  sure that all nodes can read it. One that cannot stops when it is committed, until
  it is updated. [`net`](../net/README.md) asks them.
- Call `steer` once per tick, last. Keep removed nodes running until it returns true.
- Never start an ID again with an empty directory. Add a node with a new ID.
- Authenticate peers. `step` trusts the sender ID.
- Reply to a caller only from `apply`, and match both index and term.
- Report every snapshot message with `snapshot_sent`, including lost ones.
- After any other error, drop the `Node` and open it again.
- Never delete or restore one of a node's two files without the other. A node
  whose journal is older than its Raft checkpoint refuses to open.
- Never put back an old copy of both files either. That node has forgotten votes. If
  too many nodes are lost, use `restore` for all five, before any of them starts.
  After that, messages carry the number of the restore, and `step` returns
  `OtherRestore` for those with another one.

## Limits

- 3 to 7 voters, and 4,096 bytes per command. Both come from atto-consensus.
- Events are stored twice, as events and as commands. Nothing is ever removed.
  `pack` compresses old commands. After that, a program from before it refuses the file.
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
and reorders messages, cuts the network, crashes nodes and replaces them while
owners compete.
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
