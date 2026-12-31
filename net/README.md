# Journal nodes

Five processes that keep the [journal](../docs/CONTRACT.md) in step through
[Raft](../raft/README.md), and a client for them. A command is saved once three
nodes have it on disk, so two can be lost.

## Run a node

```sh
cargo run --release -- /var/lib/atto-eventlog     # a directory with node.conf
```

`src/config.rs` describes `node.conf`. The directory also holds `ca.der`,
`cert.der`, `key.der` and one certificate for each other node and each tenant.
A node's certificate must carry the name `node-1` to `node-5`.

A node stops when it cannot be sure of its data, and says why. Start it again
with the same directory. Never delete or restore one of its files alone.

## Rules

- **The certificate decides, not the message.** Nodes and clients use separate
  ports, and each certificate is listed by hand. A client can only use streams of
  its own tenant.
- **Bad commands never enter the log.** One that a replica could not read would
  stop all five.
- **An answer means it is saved** on a majority and applied where you asked.
- **`Unknown` means it may be saved.** Send the same operation again under the
  same ID. The journal returns the first result. The client does this by itself
  until its time runs out.
- **You never read less than you have seen.** Every read names the last position
  the client knows. A node that is behind says so, and the client asks another.
- **A new owner sees everything.** It takes the stream first and reads after
  that. The old owner can no longer write.
- **The last one to take a stream owns it.** Deciding who should is not part of
  this crate.

## When a node was away

It copies what it lacks from another node, in a separate thread, and keeps taking
part in elections. It checks the copy against a digest that Raft committed before
it stores anything.

## Speed

Each batch of new entries is flushed to disk once on each node. Later work does
not wait for the disk, because Raft's log can rebuild it.

Five nodes and all clients on one busy Apple M4 Max, so all five share one disk:

| Owners | Commits per second | Median | 99th percentile |
|---|---|---|---|
| 1 | 43 | 22 ms | 47 ms |
| 8 | 102 | 77 ms | 161 ms |
| 64 | 660 | 97 ms | 181 ms |
| 256 | 2049 | 122 ms | 229 ms |

`cargo test --release --test speed -- --ignored --nocapture` repeats this.

## Limits

- Five fixed nodes, 4,096 bytes per command. No way to add or replace a node.
- Certificates are read at start. To revoke one, change every node and restart it.
- Reads run on the same thread as commits. A long read delays others.
- At most 1,024 client connections, each with its own thread.
- Nothing is ever removed from the journal.
- Nodes trust each other. A stolen node key can break the group.

## Tests

| File | Covers |
|---|---|
| `tests/failures.rs` | One failure each: killed, frozen and cut-off leaders, a node that missed the history, foreign tenants and bad commands |
| `tests/chaos.rs` | Owners compete while random nodes are killed, frozen and cut off. Then every acknowledged write must be on all five nodes, once, in its place. |

These use real processes, files and TLS connections, but on one machine. Power
loss is simulated in the [`raft`](../raft/README.md) tests.
