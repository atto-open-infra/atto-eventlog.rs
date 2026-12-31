# Bank account

One event-sourced account. Its rules are written in Atto
([`guests/bank_account.atto`](guests/bank_account.atto)), compiled ahead of
time to native code and linked into a Rust host. No interpreter or JIT runs.

- `decide` turns a command into an event, or refuses it.
- `apply_event` turns an event into a new balance. Live commands and replay use
  the same compiled function.
- The host commits the event before it changes the balance or replies.

## Run

Build `attoc-cranelift` from
[atto-source.cranelift](https://github.com/atto-lang/atto-source.cranelift),
then:

```sh
ATTOC_CRANELIFT=/path/to/attoc-cranelift cargo test
```

CI uses the compiler revision pinned in
[`bank.yml`](../../.github/workflows/bank.yml).

The main test kills the owner after it commits a withdrawal and before it
replies. A new owner replays the events, answers the retry with the original
reply, and adds no second event.

## What this does not show

- It is not a `define durable actor`. The host plays that part. The compiler
  accepts a small form of durable actor, but that form stores state, not events.
- The compiler does not check that `decide` and `apply_event` are pure. They
  only take and return integers, so they have nothing to do I/O with.
- One host and one disk. Epochs are chosen by the test, not by Raft.
