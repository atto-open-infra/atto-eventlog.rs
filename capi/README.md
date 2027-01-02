# The journal for C and C++

A C interface to the [five journal nodes](../net/README.md), and an adapter for the
event-sourced actors of [atto-source.llvm](https://github.com/atto-lang/atto-source.llvm) and
[atto-source.cranelift](https://github.com/atto-lang/atto-source.cranelift).
With it, an actor that kept its state in a file on one computer keeps it on five. Its
source and its compiled code stay the same.

| File | |
|---|---|
| `include/atto_eventlog.h` | The C functions, with their rules |
| `include/atto_eventlog_storage.hpp` | `EventlogStorage`, to use in place of `Store` |
| `src/config.rs` | What `journal.conf` holds |

## Use

```cpp
#include "atto_eventlog_storage.hpp"
#include "EventSourcedServiceV1.hpp"

EventlogStorage storage("/etc/bank/journal"); // journal.conf and the certificates
Service service(storage, place, on_effect);
```

- **Call `service.renew()` several times in each lease**, for example every second. An owner
  that is silent for one lease (5 seconds by default) loses its actors to the next one that
  asks for them.
- **One handle does one thing at a time.** A command takes about 20 ms, so give the service
  several storages if many actors write at once.
- **After `Stale`, the actor belongs to another process.** Nothing that this one still
  tries is stored.

Several actors can change in one command, so that all of them change or none does:

```cpp
#include "EventSourcedTransactionV1.hpp"

Actor alice(storage, program, "alice"), bob(storage, program, "bob");
Transaction::commit("transfer-17", {{&alice, withdraw}, {&bob, deposit}});
```

- **All actors need the same storage**, so they are in one group of nodes and belong to one
  process.
- **If one says no, none changes**, and the reply names it. A repeat gets the same answer.
- All commands together, with their events and replies, must fit in 4,096 bytes. Otherwise
  the answer is `TOO_LARGE`, and nothing is stored.
- `Service` does not have this yet.

## Change several streams together

`tests/transfer.c` is a short program that moves money, first between two groups of nodes and
then inside one. Inside one group, `atto_eventlog_append_all` is one command. Between
groups, one stream is the home, and the others prepare first. The header has the steps.

- **After every `take`, ask `atto_eventlog_in_doubt`.** A stream that waits for a decision
  takes no other command, and the process that prepared it can be gone.
- **If the home does not answer, do not decide for it.** Ask again, or take the home and
  cancel there.
- Event-sourced actors do not use the change between groups yet. If one meets a stream that
  waits, its command fails with `STREAM_RESERVED`.

## Build

`cargo build --release` gives `libatto_eventlog_c`, a shared library. It has its own copy of
SQLite, which does not get mixed up with the one of your program.

## Tests

`tests/journal.rs` calls every C function on five nodes, and compiles and runs
`tests/transfer.c`. `tests/actors.rs` and `tests/transactions.rs` need the programs that
`build.sh` compiles:

```sh
./build.sh /path/to/atto-source.llvm target/actors
ATTO_ACTOR_HOST=$PWD/target/actors/host cargo test
```

To test actors from the Cranelift compiler, set `ATTO_LLVM=/path/to/orescranelift` and
`ATTO_ACTOR_OUTPUT=.o` for `build.sh`. The runtime still comes from atto-source.llvm.

- The checks that atto-source.llvm runs on a local file also run on five nodes.
- An owner is frozen until another one takes its actors. When it wakes up, it stops.
- Owners and nodes are killed at random while bank accounts send each other money.
  Then every acknowledged command, and every transfer, must be in the journal once.

- One process moves money between five accounts while it and the nodes are killed at random.
  Then every transfer must be there once, on both sides, and every balance must be right.

`tests/machines.rs` needs root on Linux. Each node has its own virtual disk and network
address there, and packets take about 2 ms:

- Power and cables are cut at random, also the power of all five nodes at once. Every
  acknowledged command must be there afterwards. If the nodes do not sync their files,
  the test fails, as it should.
- The same with two groups, while an Atto program moves money between accounts of both. The
  program is killed too. Each time, the accounts must have everything that it reported, and
  an account may lack its side of a transfer only while it waits for the other group.
- The cable of an owner is pulled while a standby waits. The standby takes over after
  one lease.

All of it still runs on one real computer. Nothing here shows what a drive does that
says data is stored when it is not, or how a network between real machines behaves.

## Limits

- **Update the nodes first.** An actor with unconfirmed effects asks for them page by page.
  A node from before this library cannot answer that, and then the actor does not start.
- **A command has at most 4,096 bytes**, with its events, effects and reply. A larger one is
  refused as a `Fault`. A saved state has the same limit. Without one, a start reads all
  events.
- The first command of an actor also stores its event type, so a type with a long
  description does not fit.
- The saved state is a second command after every 100 events. If it gets lost, the next
  start takes longer.
- The program must be linked with a shared library. There is no static one yet.
- Not for Windows.
