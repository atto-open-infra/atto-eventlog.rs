# Journal nodes

Processes that keep the [journal](../docs/CONTRACT.md) in step through
[Raft](../raft/README.md), and a client for them. A group starts with five nodes.
A command is saved once three of them have it on disk, so two can be lost.

## Run a node

```sh
cargo run --release -- /var/lib/atto-eventlog     # a directory with node.conf
```

`src/config.rs` describes `node.conf`. The directory also holds `ca.der`,
`cert.der`, `key.der` and one certificate for each other node and each tenant.
A node's certificate must carry the name `node-` and its ID, like `node-1`.

A node stops when it cannot be sure of its data, and says why. Start it again
with the same directory. Never delete or restore one of its files alone.

## Replace a node

If a machine or its disk is lost, a new node takes its place. Nothing has to stop.

1. **Choose an ID that was never used**, higher than all before: 6, then 7.
   **Never start an old ID with an empty directory.** That node would have
   forgotten how it voted, and the group could lose saved data.
2. Give the new node an empty directory with its `node.conf` and certificates.
   It needs a `peer` line for each node that stays. Start it.
3. Tell the group. The directory here holds `admin.conf` (`src/admin.rs`) and a
   certificate that the nodes list as `admin`:

   ```sh
   atto-eventlog-net change ./operator \
     add 6 10.0.0.6:7000 10.0.0.6:7001 node-6.der remove 3
   ```

4. **Wait for `complete` before you stop a node that was removed.** Until then the
   group may still need its vote.

`add` and `remove` also work alone, for 3 to 7 nodes. `members ./operator` shows the
group. If the leader fails halfway, the next one goes on.

The other nodes learn the new address and certificate from the journal. So do
clients that are running: they ask every 30 seconds, and when no node that they know
helps them. Put the new node in the configuration of clients that
start later, and in `admin.conf`.

**If the new node does not join, read the logs.** A node says whom it refuses and
why (`refused a node at 10.0.0.6: its certificate is not listed here`), and which
node it cannot connect to. The same line comes at most once a minute. Before the
change is made, the new node is refused like any stranger.

If a second node is gone for good, end the command with `lost 4`. Otherwise the
first change is refused, because node 4 cannot say that it knows the command.

## Add, replace or withdraw a certificate

Certificates can change while the nodes run. On each node, edit `node.conf`, add the
certificate file, and then run:

```sh
atto-eventlog-net reload /var/lib/atto-eventlog
```

- **Do this on every node.** Each one decides for itself whom it lets in. A node that
  is down reads its `node.conf` when it starts.
- `tenant`, `admin` and `peer` lines can change, and the node's own `cert.der` and
  `key.der`. Everything else needs a restart.
- **When it returns, a withdrawn certificate is worth nothing on that node**, also on
  connections that are open. Commands that were accepted before may still be saved.
- **To replace a client's certificate without a gap**, list both for the same tenant,
  reload every node, give the client the new one, remove the old line and reload again.
- All of it is taken over, or nothing. If a file is missing, or something else in the
  configuration changed, the command says so and the node goes on as before.

A withdrawn owner's streams are free after one lease.

### A node's own certificate

Do this for one node at a time. Here it is node 2:

1. On every other node, put the new certificate after the old one, and reload:

   ```
   peer 2 10.0.0.2:7000 node-2.der node-2-new.der
   ```

2. On node 2, replace `cert.der` and `key.der`, and reload.
3. On every other node, leave only the new one in the line, and reload.

**Node 2 checks the new certificate first and keeps the old one if something is
wrong**: the key belongs to another certificate, the name is not `node-2`, the
authority is another one or the time is over. It also asks every other node, and
refuses if one accepts only the old certificate. A node that is down cannot be asked:
look at its `node.conf` yourself.

A node that was added later has no `peer` line on the others, because they know it
from the journal. Write one for step 1 and keep it: the journal still has the old
certificate. A node that joins after that needs this line too.

`ca.der` cannot change this way.

## Update the program

**Replace it on one node at a time, and wait until that node is back.** Owners can
keep writing. Newer and older nodes work together.

Some commands came later than others: snapshots, changes of nodes, restores. A node that
cannot read a command would stop. So before the group uses a kind for the first time,
the leader asks every node for its version. If one is too old, or says nothing for
3 seconds, the command is refused and the answer names that node. It never
enters the log.

- **You can hardly go back from an update that brings compression.** A node with more
  than `keep` + 256 commands, by default 4,352, starts to compress at once. After that
  an older program refuses its journal ("not a journal of this format"). So update
  one node first. If you must go back, replace that node with a new one.
- **Later updates can be undone until a new kind of command is used.** After that, an older
  program stops, or refuses to start. Update it, and it goes on where it was.
- The program before this check cannot say what it knows, so it counts as too old.
- **A leader from before this check does not ask.** Update all five before the first
  snapshot if any of them is that old.

## Back up and restore

Replacing nodes covers the loss of two. A backup is for when more are gone, or when
all copies are wrong in the same way.

```sh
atto-eventlog-net backup /var/lib/atto-eventlog /backups/accounts-0412
```

Run it on a node's machine, as the same user. The node can be running. The file holds
everything up to the log index that is printed. **It holds the data of all tenants,
unencrypted**, so no certificate gives access to it over the network. One node is
enough, but a node that is behind gives an older backup. Keep the file on another
machine, with the printed digest and the configuration and certificates of the nodes.

### Let a node do it

Two lines in `node.conf`, best on two of the nodes. They count from the next start:

```
backup /mnt/backups 24 7
backup_through age -r age1...      # your own public key
```

- **`backup DIRECTORY HOURS KEEP`**: one every so many hours, and how many to keep. The
  first one is made at once. Each is a full copy. The directory must exist, so that a disk
  that is not mounted is noticed. Use another disk, or better another machine. Nodes and
  groups can share one directory: each touches only its own files.
- **`backup_through PROGRAM WORDS...`**: the backup goes through this program, which reads
  its standard input and writes to its standard output. With [age](https://age-encryption.org)
  the node needs only the public key. **Keep the private key somewhere else**, and not only
  once: without it, no backup can be read. There is no shell, so no quotes or pipes.
  `backup` by hand uses the program too. **Without this line, backups are not encrypted.**
- **Each backup is restored once as a test** before it gets its name. All commands run
  again in `backup-test` in the directory of the node, and the result must have the same
  digest. The test reads what the program reads, not what it writes. **So restore one
  yourself now and then, with the private key.**
- The test needs a processor for a while, and four times the size of the journal as free
  space on the disk of the node. Without that space, the file is made without a test and
  ends with `.untested` instead of `.backup`.
- If anything fails, nothing is deleted, and the node tries again after ten minutes. The
  reason is in its log. A new backup deletes the oldest ones, but never the newest tested one.

To restore an encrypted one, use `-` for the file in step 3 below:

```sh
age -d -i key.txt /mnt/backups/accounts-4-1798848000.backup |
  atto-eventlog-net restore /var/lib/atto-eventlog - 1
```

To restore:

1. **Stop every node of the old group**, and make sure that none comes back.
2. Give five machines a directory with `node.conf` and certificates, for nodes 1 to 5
   and with the same `group`. The directories have no `raft.db` and no `journal.db`.
3. On each one, with the same file:

   ```sh
   atto-eventlog-net restore /var/lib/atto-eventlog /backups/accounts-0412 1
   ```

   The last number counts the restores of this group. Use a higher one than ever before,
   **also if the last restore was given up**.
4. **Compare what the five print.** It must be equal.
5. Only now start the nodes. One that starts with an empty directory would vote as if
   nothing had ever happened.

What to expect after it:

- **Everything after the backup is gone**, also writes that were acknowledged. Effects
  that an owner carried out after the backup may happen again, under the same ID.
- **Every owner must take its stream again** and read it again. Until then it gets
  `StaleEpoch`. A running client can go on.
- The group has nodes 1 to 5. Others must be added again, from 6.
- Log indexes, and so epochs, go on far above all old ones.
- **Old nodes and restored ones refuse each other's messages**, and log
  `is from another group`. Replace an old node that came back like a lost one. If three
  old ones are running, they are still the old group and can go on.
- All nodes need a version that knows restores.

The digest finds damage. It does not find a backup that someone changed on purpose,
unless you compare it with the one that was printed.

On an Apple M4 Max, a backup of 200,000 commands with 200 bytes of data each
(64 MiB) took 2.6 seconds, and the restore 12 seconds.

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
- **A stream stays with an owner that is there.** An owner renews its lease. Others
  can take the stream once the owner releases it, or is silent for one lease
  (`lease` in `node.conf`, 5 seconds by default).
- **Only an administrator changes the group.** The journal records each change, and
  the leader carries it out. An administrator cannot read or write streams.
- **A lease is never a permission to write.** It only holds others back. If two
  processes both believe that they own a stream, the journal still accepts just
  the newer one.
- **Several commands can go at once.** `Stream::append_each` sends up to 64 commands of
  one owner together, which takes about as long as one. They stay separate commands with
  separate results: after a failure, any number of them from the start may be there.
  Older nodes get them one at a time.
- **A change to several streams is one command.** `Client::append_all` commits on all of
  them or on none, for example a transfer between two accounts. The caller owns all of
  them. All nodes must run a version that knows it, or the answer is `Outdated` and
  nothing changes. Before the first use, all nodes must be up to say that they know it.
  `resolve_all` looks up the outcome.

## Leases

Only the leader knows the leases, in memory
([atto-leases.rs](https://github.com/atto-open-infra/atto-leases.rs)). In the log,
every renewal would be kept forever. A new leader does not know what the last one
granted, so it treats every owned stream as held for one lease. No clocks are
compared between machines.

## When a node was away

It copies what it lacks from another node, in a separate thread, and keeps taking
part in elections. It checks the copy against a digest that Raft committed before
it stores anything.

Meanwhile the leader keeps the log that this node needs next, up to 16,384 entries
more than `keep`. So a node catches up if it copies faster than the others write.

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

- 3 to 7 nodes, 4,096 bytes per command. That includes all parts of an `append_all`.
- One `append_all` stays in one group and with one tenant.
- Between groups, use `Stream::prepare` and the rest of that
  [protocol](../docs/CONTRACT.md#streams-in-different-files-or-groups). Each group
  answers only for its own streams.
- The journal keeps the addresses and the certificate that a node was added with. To
  change them, put a `peer` line in every other node's file and reload. Clients do not
  learn a new address this way.
- At most 256 certificates of tenants and administrators.
- A client that is away while all its nodes are replaced needs the new addresses.
- Reads run on the same thread as commits. A long read delays others.
- At most 1,024 client connections, each with its own thread.
- Nothing is ever removed from the journal. See the next section.
- Nodes trust each other. A stolen node key can break the group.

## Watch the nodes

With the line `metrics FILE` in `node.conf`, a node writes its numbers to that file
every ten seconds, in the text format of Prometheus. Put it where the node exporter's
textfile collector looks, with the ending `.prom`. There is no new port, and no tenant or
content is in it. All names start with `atto_eventlog_`:

| Name | Use |
|---|---|
| `leader` | 1 on the node that leads. One that stopped leaves its 1 behind, see `written_seconds` |
| `applied_index` | A node is behind by the difference to the highest one in the group |
| `commit_seconds` | Histogram of the time until a command took effect, on the node that led |
| `waiting_commands`, `not_committed_total` | Commands without a majority, and those that got no result, by reason |
| `disk_low`, `disk_free_bytes`, `journal_bytes` | Alert if `disk_low` is 1 |
| `backup_seconds` | Time of the last tested backup, or 0. Only nodes that make any have it. Alert if it is older than two intervals |
| `written_seconds` | Alert if it is older than a minute: the node is not running |
| `term`, `voters`, `log_start_index`, `commands_total` | For a closer look |

If the file cannot be written, the node says so in its log and goes on.

[alerts.yml](alerts.yml) has rules for Prometheus: no leader, writes refused, a node that
is stopped, missing or behind, a full disk, slow commands, and no recent backup.
`alerts.test.yml` tests them. Change the limits to what fits your group.

## Disk use

Each node has the whole history. An event is stored as an event, and once more in the
command that added it. Old commands are compressed, 256 at a time, while the node
runs. Bytes per command on each node, for generated events with about half random
content, one event and one short receipt in each:

| Event | Before | Now |
|---|---|---|
| 64 bytes | 744 | 540 |
| 300 bytes | 1,223 | 883 |
| 1,000 bytes | 2,957 | 1,996 |

215 of them are the receipt, which is why a repeated command counts only once. A
journal from an older version does not get smaller. It uses the free space for what
comes next. To give that space back to the disk, stop the node and run this on its
machine, one node at a time:

```sh
atto-eventlog-net shrink DIRECTORY
```

- It compresses what is left to compress, and rebuilds the file. While it runs, it can
  need twice the size of the journal as free space.
- It refuses while the node runs. If it is interrupted, or the disk gets full, the
  journal keeps its size and content. Run it again, or start the node.
- The node gets what it missed when it starts, like after any other stop.

### When the disks get full

When most nodes are almost full, the group refuses new commands and names those
nodes (`Full`). Reading goes on, owners keep their streams, and nothing that was
stored is lost. Almost full means less than 5% of the disk free, but at least 64 MB and
at most 1 GB. `reserve MB` in `node.conf` sets another limit. Either make room, or
replace one of the nodes by one with a larger disk, which works as usual.

- A promised transaction can still end: `commit_prepared` and `cancel` are never refused
  for this. But nobody new can own a stream until there is room.
- As long as a majority has room, the group goes on. A node whose disk is really full
  then stops. It says so in its log long before.
- Nodes from before this check do not say how much room they have, and count as if they
  had enough.
- On systems other than Unix, nothing is measured.

## Tests

| File | Covers |
|---|---|
| `tests/failures.rs` | One failure each: killed, frozen and cut-off leaders, a node that missed the history, foreign tenants, bad commands, live and silent owners |
| `tests/members.rs` | A lost node is replaced, all five are replaced one by one while an owner writes, the leader fails during a change, and who may change what |
| `tests/versions.rs` | Nodes of a real older version in the same group: what they cannot read is refused, they go on after an update, and a group is updated while an owner writes. Needs that program, see the file |
| `tests/metrics.rs` | The numbers are there and right, tell nothing about tenants, and a node works without them |
| `tests/space.rs` | Nodes without room: two do not matter, three stop new work only, and replacing one repairs the group |
| `tests/shrink.rs` | A running node refuses to be shrunk. A stopped one gets smaller and goes on |
| `tests/each.rs` | Commands that go at once take effect once and in order, also when leaders are killed |
| `tests/reload.rs` | The certificates of a tenant and of every node are replaced while it writes, clients come and go, and a bad list or certificate changes nothing |
| `tests/restore.rs` | All five nodes are lost after a backup of a running one. A new group goes on without the old owners, an old machine comes back, and a node is replaced |
| `tests/backups.rs` | A node makes backups through a program, tests and deletes them, and a new group goes on from one. A missing directory, a program that fails and a full disk lose no backup |
| `tests/chaos.rs` | Owners compete while random nodes are killed, frozen, cut off and replaced. Then every acknowledged write must be on every node, once, in its place. |
| `tests/transfers.rs` | Rivals move money between four accounts during the same faults. Then every node has the same history, every transfer is complete or absent, and no money is lost |
| `tests/groups.rs` | The same between two groups of five nodes, both with faults, while the programs that move the money vanish halfway |

These use real processes, files and TLS connections, but on one machine. Power
loss is simulated in the [`raft`](../raft/README.md) tests, and with a virtual disk
for each node in [`capi`](../capi/README.md#tests).
