# Guide: a bank on five computers

This example is a small bank. Its accounts are event-sourced actors, and five nodes keep
their events. It shows transfers, the loss of two nodes, a backup, and a restore after all
five are lost.

| File | |
|---|---|
| `bank.atto` | The account: its state, its commands and its events |
| `bank.cpp` | The program that runs the accounts |
| `run.sh` | Builds everything, starts five nodes on this computer, and checks every balance |

## Run it

You need cargo, protoc, clang, SQLite, openssl, and a checkout of
[atto-source.llvm](https://github.com/atto-lang/atto-source.llvm) at the commit that
`.github/workflows/example.yml` names.

```sh
cargo build --locked --manifest-path atto-source.llvm/nominal-compiler/Cargo.toml --bin atto-llvm
examples/bank/run.sh atto-source.llvm /tmp/bank
```

After the first build, the run takes less than a minute. It leaves all files in `/tmp/bank`,
so you can look at the configuration and the logs. Delete that directory before you run it
again.

## How an account works

An account does not store its balance. It stores what happened: opened, deposited, withdrawn.
The balance is what these events add up to.

- **`decide` gets a command and answers with events, or with a refusal.** It changes nothing.
- **`apply_event` computes the state after an event.** It runs for a new event, and again when
  the account is read after a crash. So it must not depend on anything else, such as the time.
- **Events stay forever.** Add new cases at the end of `Event`, and never change the old ones.

## What the program must do

- **Give each payment an ID, and use it again when you retry.** If the answer gets lost, you
  cannot know whether the payment was made. With the same ID it is made once. `run.sh` sends
  `pay-2` twice, and the second answer is `done before`.
- **Use `Transaction::commit` for a transfer.** Both accounts change, or none. Two separate
  commands could stop in the middle.
- **Renew the accounts that you keep open.** An account belongs to one process at a time. The
  owner has a lease, 5 seconds by default. If it is silent for that long, another process can
  take the account. `bank.cpp` lets go of its accounts after each command. A server keeps
  them open, and calls `renew()` several times in each lease.
- **After `Stale`, stop using that account.** It belongs to another process now.

## What the nodes do

A payment is done once three of the five nodes have it on disk. So two can fail, and nothing
is lost and work goes on. If three fail, nobody gets an answer until one of them is back.

Put each node on its own computer. `run.sh` starts all five on one, which is only good for a
trial. Each node has a directory with its configuration, its certificate and its data. The
certificate has the name `node-N` and is signed by your own authority; `certificate` in
`run.sh` shows how to make one. Keep the key of the authority away from the nodes.

## Backups

Five nodes protect you from broken computers, but not from a mistake that reaches all of
them, or from a fire that destroys all of them. So keep backups somewhere else.

- **What came after the backup is lost.** In the example that is `pay-5`. Whoever sent it can
  send it again with the same ID. The payments in the backup are not made twice.
- **Restore all five nodes from the same backup before you start one.** The output must be the
  same on all five.
- **Use a higher number for each restore** (the `1` at the end of the command). Nodes from
  before a restore do not belong to the new group.

## Before you use this for real

- [Run a node](../../net/README.md#run-a-node), [replace one](../../net/README.md#replace-a-node),
  and [update the program](../../net/README.md#update-the-program)
- [Backups](../../net/README.md#back-up-and-restore)
- [What to watch](../../net/README.md#watch-the-nodes), and [disk use](../../net/README.md#disk-use)
- [Limits of the nodes](../../net/README.md#limits) and of [the C interface](../../capi/README.md#limits)
- The [language and the guarantees of these
  actors](https://github.com/atto-lang/atto-source.llvm/blob/main/docs/EVENT_SOURCED_ACTORS_V1.md)
