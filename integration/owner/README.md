# Atto actors that own their streams

Two bank accounts, `alice` and `bob`, as ordinary Atto actors
([`guests/account.atto`](guests/account.atto)) in one native program. Each
actor's state is its events, which five [journal nodes](../../net/README.md)
keep. Kill the program at any point and the next one goes on where it was.

An account does four things:

1. **Loads.** It starts from its last snapshot, if it knows that form, and applies
   the later events one by one.
2. **Decides.** A command becomes an event or a refusal. Its balance stays as it is.
3. **Waits.** It asks the journal to save, and answers other commands with `busy`.
   Other actors keep working.
4. **Answers.** Once the event is saved, it changes the balance and replies. After
   every 50 events it also saves a snapshot, without waiting for it.

`atto-eventlog-owner` runs the program and carries lines between it and the
journal. It takes the stream first, so an older owner cannot save anything more.
Start it twice, and the second one is a standby: it waits until the first ends,
or is silent for one [lease](../../net/README.md#leases).
It does not know what an account is, so other programs can use it too.

## Run

```sh
./build.sh /path/to/atto-source.cranelift /path/to/atto-source.llvm target/account
cargo run -- DIRECTORY target/account/native-cli --carriers 2 --
ATTO_ACCOUNT=$PWD/target/account/native-cli cargo test
```

[`src/config.rs`](src/config.rs) describes the directory. A customer writes
`alice ID deposit 100`. The answers are:

| Answer | Meaning |
|---|---|
| `alice ID accepted:100` | Saved. The balance is 100. |
| `alice ID refused:100` | Saved as refused. |
| `alice ID conflict` | This ID already belongs to another command. |
| `alice ID busy` | Not saved, because the account is busy or not open yet. Ask again. |
| `alice ID unknown` | It may be saved. Ask the next owner under the same ID. |
| `alice ID closed` | Not saved. This owner lost the stream. |
| `unreadable ...` | Not a command for one of these streams. |

It also prints `waiting alice` while another process has the stream, `open alice 7`
when it owns the stream with seven events, `restored alice 5` before that if it
started from a snapshot, and `lost alice ...` when it no longer
does. When its input ends, it answers what is open and hands the streams over.

## Lines between host and program

Each is one line of words. `S` is the stream's name.

| To the program | |
|---|---|
| `restore S COUNT TEXT` | A snapshot of the state after `COUNT` events. Ignore it if you do not know its form. |
| `event S TEXT` | One saved event, in order |
| `page S` | Say how many events you have |
| `ready S` | That was all of them |
| `ask S ID WORDS...` | A customer's command |
| `saved S ID` | It is saved |
| `repeated S ID RECEIPT` | This ID was saved before, with this receipt |
| `conflict S ID` | This ID was saved before for another request |
| `lost S` | Stop |

| From the program | |
|---|---|
| `at S COUNT` | Answer to `page` |
| `append S ID COUNT REQUEST EVENT RECEIPT` | Save this if there are still `COUNT` events. `-` is no event. |
| `snapshot S COUNT TEXT` | Save this state. `COUNT` is all your events. There is no answer. |
| `reply S ID WORDS...` | For the customer |

An actor that sees something impossible closes itself. The next owner starts
again from the events.

## Tests

`tests/owner.rs` kills an owner after the event is saved and before anyone
hears of it, freezes one until it is replaced, and lets a standby follow an
orderly end. `tests/chaos.rs`
kills owners and nodes at random. Then every accepted change must be in the
journal once, with the balance that the customer was told.

CI builds the compiler and runtime pinned in
[`owner.yml`](../../.github/workflows/owner.yml).

## What this does not show

- It is not a `define durable actor`, and the compiler does not check that
  `decide` and `apply_event` are pure.
- The host is a separate process, because actors in this compiler cannot open
  connections or wait for an answer from another actor yet.
- The two names are fixed in the program. Actor state cannot hold a list of
  accounts yet.
- One command per account at a time.
- After `lost`, only a new process can take the stream again.
- A snapshot is one word of text and fits in one command, about 4,000 bytes.
- Nothing checks that a snapshot is the result of the events before it. A wrong
  `snapshot` line gives the next owner a wrong state.
