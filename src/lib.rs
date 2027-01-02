//! Fenced, append-only event journal for one host, stored in SQLite.
//! The contract is in docs/CONTRACT.md. This crate runs no actor code.
//! Calls block on disk, so keep them off scheduler threads.

pub mod actor;
pub mod backup;
mod chain;
pub mod command;
mod members;
mod pieces;
mod prepared;
mod replica;
mod several;
mod snapshot;
mod stream;

use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use std::path::Path;
use std::time::Duration;

pub use members::{Members, Peer, NODES};
pub use prepared::{Decision, InDoubt, Preparation, TransactionId};
pub use replica::{check_image, Outcome, Replica};
pub use several::{AllAppended, Part, MAX_STREAMS};
pub use snapshot::Snapshot;
pub use stream::{InvalidStream, Key, StreamId, MAX_NAME};

/// Events in one append.
pub const MAX_EVENTS: usize = 256;
/// Bytes in one event, outbox entry, request or receipt.
pub const MAX_ITEM: usize = 64 * 1024;
/// Bytes in one append, all parts together.
pub const MAX_BATCH: usize = 1024 * 1024;
/// Bytes in an operation ID.
pub const MAX_OPERATION: usize = 128;
/// Rows returned by one read.
pub const MAX_PAGE: u32 = 1024;

const FORMAT: i64 = 1;

/// What the storage layer refused or could not establish.
#[derive(Debug)]
pub enum Error {
    /// The caller's epoch is not the stream's current owner epoch.
    StaleEpoch { current: i64 },
    /// No owner has fenced this stream.
    UnknownStream,
    /// The stream moved past the sequence the caller decided against.
    SequenceConflict { head: i64 },
    /// The operation ID was already used for a different request.
    OperationConflict,
    /// A size, count or identifier is outside the documented limits.
    Limit,
    /// No sequence number is left.
    Exhausted,
    /// Stored history is missing, reordered or altered. Nothing was returned.
    CorruptHistory { sequence: i64 },
    /// Commit was requested and its result is not known. Use `resolve`.
    OutcomeUnknown(rusqlite::Error),
    /// The file is not a journal of this format.
    Format,
    /// Committed entries must be applied in order, without gaps.
    Gap { applied: u64 },
    /// A committed command this version cannot read. Stop and upgrade.
    UnknownCommand { index: u64 },
    /// The history has commands of this level, which this version cannot read.
    TooOld { level: u32 },
    /// Another replica's history or checkpoint disagrees with this one.
    HistoryMismatch,
    /// The group cannot change like that: the new node's ID is not higher than
    /// all before it, the other node is not a member, or too few or too many
    /// nodes would be left.
    Members,
    /// A backup cannot be used, and why.
    Backup(&'static str),
    /// A backup could not be read or written.
    File(std::io::Error),
    /// The stream waits for the decision of a transaction, see `in_doubt`. Until then it
    /// takes no other command.
    Reserved,
    /// The transaction cannot commit in this stream, which never promised that.
    NotPrepared,
    /// Why one part of `append_all` was refused. No part was stored.
    Part { part: usize, error: Box<Error> },
    /// The storage engine failed before commit was requested.
    Storage(rusqlite::Error),
}

impl From<rusqlite::Error> for Error {
    fn from(error: rusqlite::Error) -> Self {
        Self::Storage(error)
    }
}

impl From<std::io::Error> for Error {
    fn from(error: std::io::Error) -> Self {
        Self::File(error)
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::StaleEpoch { current } => write!(f, "stale owner epoch, current is {current}"),
            Self::UnknownStream => write!(f, "stream has never been fenced"),
            Self::SequenceConflict { head } => write!(f, "stream head is {head}"),
            Self::OperationConflict => write!(f, "operation ID used for a different request"),
            Self::Limit => write!(f, "limit exceeded"),
            Self::Backup(why) => write!(f, "cannot use this backup: {why}"),
            Self::File(error) => write!(f, "{error}"),
            Self::Exhausted => write!(f, "sequence exhausted"),
            Self::CorruptHistory { sequence } => write!(f, "corrupt history at {sequence}"),
            Self::OutcomeUnknown(e) => write!(f, "commit outcome unknown: {e}"),
            Self::Format => write!(f, "not a journal of this format"),
            Self::Gap { applied } => write!(f, "entries must continue from {applied}"),
            Self::UnknownCommand { index } => {
                write!(
                    f,
                    "update this program: it cannot read the command at {index}"
                )
            }
            Self::TooOld { level } => write!(
                f,
                "update this program: the group uses level {level}, and this one knows {}",
                command::LEVEL
            ),
            Self::HistoryMismatch => write!(f, "history differs from the committed digest"),
            Self::Members => write!(f, "the group cannot change like that"),
            Self::Reserved => write!(f, "the stream waits for another transaction"),
            Self::NotPrepared => write!(f, "the transaction was not prepared here"),
            Self::Part { part, error } => write!(f, "part {part}: {error}"),
            Self::Storage(e) => write!(f, "storage: {e}"),
        }
    }
}

impl std::error::Error for Error {}

pub type Result<T> = std::result::Result<T, Error>;

/// One domain event to append.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Event {
    /// Stable type number. Never derived from a source name.
    pub kind: u32,
    pub schema: u32,
    pub payload: Vec<u8>,
}

/// One event read back, with its position.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Recorded {
    pub sequence: i64,
    /// Epoch of the owner that wrote it.
    pub epoch: i64,
    pub event: Event,
}

/// One command's complete durable effect.
#[derive(Clone, Copy, Debug)]
pub struct Append<'a> {
    pub epoch: i64,
    /// The head the decision was made against.
    pub expected: i64,
    /// Stable across retries of the same request.
    pub operation: &'a str,
    /// Canonical request bytes. Only their digest is stored.
    pub request: &'a [u8],
    /// Empty when the command was refused or changed nothing.
    pub events: &'a [Event],
    /// The reply to give, now and on every retry.
    pub receipt: &'a [u8],
    /// External effects to deliver after commit.
    pub outbox: &'a [Vec<u8>],
}

/// The durable record of one operation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Receipt {
    /// Stream head after the operation.
    pub head: i64,
    /// Events the operation added.
    pub events: i64,
    pub reply: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Appended {
    Committed(Receipt),
    /// An exact retry. Nothing was written.
    Replayed(Receipt),
}

impl Appended {
    pub fn receipt(&self) -> &Receipt {
        match self {
            Self::Committed(r) | Self::Replayed(r) => r,
        }
    }
}

/// One undelivered external effect. (operation, position) is its stable ID.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Effect {
    pub operation: String,
    pub position: i64,
    pub payload: Vec<u8>,
}

/// One open journal file. Several may be open on the same file.
pub struct Journal {
    db: Connection,
}

impl Journal {
    /// Open or create a journal on a local filesystem.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_as(path.as_ref(), &[FORMAT], "")
    }

    /// `extra` adds tables for a file format built on this one. A new file gets the
    /// first of `formats`.
    fn open_as(path: &Path, formats: &[i64], extra: &str) -> Result<Self> {
        Self::open_mode(path, formats, extra, true)
    }

    fn open_mode(path: &Path, formats: &[i64], extra: &str, create: bool) -> Result<Self> {
        let mut db = if create {
            Connection::open(path)?
        } else {
            Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE)?
        };
        db.busy_timeout(Duration::from_secs(5))?;
        // More than one command needs, so that SQLite reads each statement only once.
        db.set_prepared_statement_cache_capacity(64);
        let mode: String = db.query_row("PRAGMA journal_mode=WAL", [], |r| r.get(0))?;
        if !mode.eq_ignore_ascii_case("wal") {
            return Err(Error::Format);
        }
        // fullfsync matters on macOS, where fsync does not flush the drive.
        db.execute_batch("PRAGMA synchronous=FULL; PRAGMA fullfsync=ON; PRAGMA foreign_keys=ON;")?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let version: i64 = tx.query_row("PRAGMA user_version", [], |r| r.get(0))?;
        let tables: i64 = tx.query_row("SELECT count(*) FROM sqlite_master", [], |r| r.get(0))?;
        match (version, tables) {
            (found, 1..) if formats.contains(&found) => {}
            (0, 0) if create => {
                tx.execute_batch(SCHEMA)?;
                if formats[0] != actor::FORMAT {
                    tx.execute_batch(PERMANENT)?;
                }
                tx.execute_batch(extra)?;
                tx.pragma_update(None, "user_version", formats[0])?;
            }
            _ => return Err(Error::Format),
        }
        tx.execute_batch(snapshot::SCHEMA)?;
        tx.execute_batch(prepared::SCHEMA)?;
        tx.commit()?;
        Ok(Self { db })
    }

    /// Install `epoch` as the stream's only writer and return its head.
    /// Call this before reading history: afterwards no older owner can append.
    /// The ownership authority must issue each epoch to one owner. Repeating
    /// the current epoch succeeds, so a lost reply can be retried.
    pub fn fence(&mut self, stream: &StreamId, epoch: i64) -> Result<i64> {
        if epoch < 1 {
            return Err(Error::Limit);
        }
        let id = stream.encode();
        let tx = self.write()?;
        let current = find(&tx, &id)?;
        if let Some(s) = current.as_ref().filter(|s| epoch < s.epoch) {
            return Err(Error::StaleEpoch { current: s.epoch });
        }
        let head = install(&tx, &id, current, epoch)?;
        tx.commit().map_err(Error::OutcomeUnknown)?;
        Ok(head)
    }

    /// Commit one command: its events, receipt and outbox, or none of them.
    /// Checks run in this order: epoch, operation ID, expected sequence.
    pub fn append(&mut self, stream: &StreamId, append: Append<'_>) -> Result<Appended> {
        check_limits(&append)?;
        let id = stream.encode();
        let request = chain::request(append.request);
        let tx = self.write()?;
        let result = store(&tx, &id, &append, &request)?;
        if matches!(result, Appended::Committed(_)) {
            tx.commit().map_err(Error::OutcomeUnknown)?;
        }
        Ok(result)
    }

    /// Look up an operation after an unknown outcome. `None` means it is not
    /// committed and no commit was in progress. Resubmitting the same request
    /// under the same ID is then safe. A new ID is not.
    pub fn resolve(
        &mut self,
        stream: &StreamId,
        epoch: i64,
        operation_id: &str,
        request: &[u8],
    ) -> Result<Option<Receipt>> {
        let id = stream.encode();
        // A write transaction waits for any commit already in progress.
        let tx = self.write()?;
        owned(&tx, &id, epoch)?;
        operation(&tx, &id, operation_id, &chain::request(request))
    }

    /// Read verified events after `after`, oldest first. An empty page means
    /// the end. A damaged page returns no events at all.
    pub fn read(&mut self, stream: &StreamId, after: i64, limit: u32) -> Result<Vec<Recorded>> {
        if after < 0 || limit == 0 || limit > MAX_PAGE {
            return Err(Error::Limit);
        }
        let id = stream.encode();
        // One snapshot, so the head and the rows agree.
        let tx = self.db.transaction()?;
        let current = find(&tx, &id)?.ok_or(Error::UnknownStream)?;
        if after > current.head {
            return Err(Error::Limit);
        }
        let mut digest = if after == 0 {
            chain::genesis(&id)
        } else {
            tx.query_row(
                "SELECT digest FROM events WHERE stream=?1 AND sequence=?2",
                params![id, after],
                |r| r.get(0),
            )
            .optional()?
            .ok_or(Error::CorruptHistory { sequence: after })?
        };
        let mut page = Vec::new();
        let mut last = after;
        {
            let mut select = tx.prepare_cached(
                "SELECT sequence,epoch,operation,kind,schema,payload,digest FROM events
                 WHERE stream=?1 AND sequence>?2 ORDER BY sequence LIMIT ?3",
            )?;
            let mut rows = select.query(params![id, after, limit])?;
            while let Some(row) = rows.next()? {
                last += 1;
                let sequence: i64 = row.get(0)?;
                let epoch: i64 = row.get(1)?;
                let operation: String = row.get(2)?;
                let event = Event {
                    kind: row.get(3)?,
                    schema: row.get(4)?,
                    payload: row.get(5)?,
                };
                let stored: [u8; 32] = row.get(6)?;
                digest = chain::event(&digest, sequence, epoch, &operation, &event);
                if sequence != last || digest != stored {
                    return Err(Error::CorruptHistory { sequence: last });
                }
                page.push(Recorded {
                    sequence,
                    epoch,
                    event,
                });
            }
        }
        // A short page must end exactly at the recorded head.
        let short = page.len() < limit as usize;
        if last > current.head
            || (short && last != current.head)
            || (last == current.head && digest != current.digest)
        {
            return Err(Error::CorruptHistory { sequence: last });
        }
        Ok(page)
    }

    /// Undelivered effects of this stream, oldest first. Only the current
    /// owner may dispatch. Delivery can repeat, so receivers must deduplicate.
    pub fn pending(&mut self, stream: &StreamId, epoch: i64, limit: u32) -> Result<Vec<Effect>> {
        self.pending_after(stream, epoch, 0, limit)
    }

    /// The same without the first `skip`. Those do not change while the owner
    /// confirms nothing.
    pub fn pending_after(
        &mut self,
        stream: &StreamId,
        epoch: i64,
        skip: u32,
        limit: u32,
    ) -> Result<Vec<Effect>> {
        if limit == 0 || limit > MAX_PAGE {
            return Err(Error::Limit);
        }
        let id = stream.encode();
        let tx = self.db.transaction()?;
        owned(&tx, &id, epoch)?;
        let mut select = tx.prepare_cached(
            "SELECT operation,position,payload FROM outbox
             WHERE stream=?1 AND delivered=0 ORDER BY entry LIMIT ?2 OFFSET ?3",
        )?;
        let rows = select.query_map(params![id, limit, skip], |r| {
            Ok(Effect {
                operation: r.get(0)?,
                position: r.get(1)?,
                payload: r.get(2)?,
            })
        })?;
        Ok(rows.collect::<std::result::Result<_, _>>()?)
    }

    /// Record that a receiver confirmed one effect. Repeating it is harmless.
    pub fn delivered(&mut self, stream: &StreamId, epoch: i64, effect: &Effect) -> Result<bool> {
        let id = stream.encode();
        let tx = self.write()?;
        let found = confirm(&tx, &id, epoch, &effect.operation, effect.position)?;
        tx.commit().map_err(Error::OutcomeUnknown)?;
        Ok(found)
    }

    fn write(&mut self) -> Result<Transaction<'_>> {
        Ok(self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?)
    }
}

struct Head {
    epoch: i64,
    head: i64,
    digest: [u8; 32],
}

fn find(tx: &Transaction<'_>, id: &[u8]) -> Result<Option<Head>> {
    Ok(tx
        .prepare_cached("SELECT epoch,head,digest FROM streams WHERE id=?1")?
        .query_row([id], |r| {
            Ok(Head {
                epoch: r.get(0)?,
                head: r.get(1)?,
                digest: r.get(2)?,
            })
        })
        .optional()?)
}

fn owned(tx: &Transaction<'_>, id: &[u8], epoch: i64) -> Result<Head> {
    let head = find(tx, id)?.ok_or(Error::UnknownStream)?;
    if head.epoch != epoch {
        return Err(Error::StaleEpoch {
            current: head.epoch,
        });
    }
    Ok(head)
}

/// Make `epoch` the owner. The caller has checked that it may.
fn install(tx: &Transaction<'_>, id: &[u8], current: Option<Head>, epoch: i64) -> Result<i64> {
    let Some(stream) = current else {
        tx.prepare_cached("INSERT INTO streams(id,epoch,head,digest) VALUES(?1,?2,0,?3)")?
            .execute(params![id, epoch, chain::genesis(id)])?;
        return Ok(0);
    };
    tx.prepare_cached("UPDATE streams SET epoch=?2 WHERE id=?1")?
        .execute(params![id, epoch])?;
    Ok(stream.head)
}

/// Write one command. A refusal happens before the first write.
fn store(
    tx: &Transaction<'_>,
    id: &[u8],
    append: &Append<'_>,
    request: &[u8; 32],
) -> Result<Appended> {
    let current = owned(tx, id, append.epoch)?;
    if let Some(receipt) = operation(tx, id, append.operation, request)? {
        return Ok(Appended::Replayed(receipt));
    }
    prepared::free(tx, id)?;
    let head = advance(&current, append)?;
    insert(tx, id, append, request, &current, head).map(Appended::Committed)
}

/// The head after this append, if it was decided against the current one.
fn advance(current: &Head, append: &Append<'_>) -> Result<i64> {
    if current.head != append.expected {
        return Err(Error::SequenceConflict { head: current.head });
    }
    let count = append.events.len() as i64;
    current.head.checked_add(count).ok_or(Error::Exhausted)
}

/// Write one command after all checks.
fn insert(
    tx: &Transaction<'_>,
    id: &[u8],
    append: &Append<'_>,
    request: &[u8; 32],
    current: &Head,
    head: i64,
) -> Result<Receipt> {
    let count = append.events.len() as i64;
    let mut digest = current.digest;
    let mut insert = tx.prepare_cached(
        "INSERT INTO events(stream,sequence,epoch,operation,kind,schema,payload,digest)
         VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",
    )?;
    for (index, event) in append.events.iter().enumerate() {
        let sequence = current.head + 1 + index as i64;
        digest = chain::event(&digest, sequence, append.epoch, append.operation, event);
        insert.execute(params![
            id,
            sequence,
            append.epoch,
            append.operation,
            event.kind,
            event.schema,
            event.payload,
            digest
        ])?;
    }
    tx.prepare_cached(
        "INSERT INTO operations(stream,operation,request,head,events,reply)
         VALUES(?1,?2,?3,?4,?5,?6)",
    )?
    .execute(params![
        id,
        append.operation,
        request,
        head,
        count,
        append.receipt
    ])?;
    for (position, payload) in (0i64..).zip(append.outbox) {
        tx.prepare_cached(
            "INSERT INTO outbox(stream,operation,position,payload) VALUES(?1,?2,?3,?4)",
        )?
        .execute(params![id, append.operation, position, payload])?;
    }
    tx.prepare_cached("UPDATE streams SET head=?2,digest=?3 WHERE id=?1")?
        .execute(params![id, head, digest])?;
    Ok(Receipt {
        head,
        events: count,
        reply: append.receipt.to_vec(),
    })
}

fn confirm(
    tx: &Transaction<'_>,
    id: &[u8],
    epoch: i64,
    operation: &str,
    position: i64,
) -> Result<bool> {
    owned(tx, id, epoch)?;
    let found = tx
        .prepare_cached(
            "UPDATE outbox SET delivered=1 WHERE stream=?1 AND operation=?2 AND position=?3",
        )?
        .execute(params![id, operation, position])?;
    Ok(found == 1)
}

fn operation(
    tx: &Transaction<'_>,
    id: &[u8],
    operation: &str,
    request: &[u8; 32],
) -> Result<Option<Receipt>> {
    let found: Option<([u8; 32], Receipt)> = tx
        .prepare_cached(
            "SELECT request,head,events,reply FROM operations WHERE stream=?1 AND operation=?2",
        )?
        .query_row(params![id, operation], |r| {
            Ok((
                r.get(0)?,
                Receipt {
                    head: r.get(1)?,
                    events: r.get(2)?,
                    reply: r.get(3)?,
                },
            ))
        })
        .optional()?;
    match found {
        None => Ok(None),
        Some((original, receipt)) if original == *request => Ok(Some(receipt)),
        Some(_) => Err(Error::OperationConflict),
    }
}

fn check_limits(a: &Append<'_>) -> Result<()> {
    let items = a
        .events
        .iter()
        .map(|e| e.payload.len())
        .chain(a.outbox.iter().map(Vec::len))
        .chain([a.request.len(), a.receipt.len()]);
    let mut total = 0;
    for size in items {
        if size > MAX_ITEM {
            return Err(Error::Limit);
        }
        total += size;
        if total > MAX_BATCH {
            return Err(Error::Limit);
        }
    }
    let named = !a.operation.is_empty() && a.operation.len() <= MAX_OPERATION;
    if !named || a.expected < 0 || a.events.len() > MAX_EVENTS || a.outbox.len() > MAX_EVENTS {
        return Err(Error::Limit);
    }
    Ok(())
}

// The triggers stop accidental edits through any connection. The digest chain
// detects edits made around them.
const SCHEMA: &str = "
CREATE TABLE streams(
  id BLOB PRIMARY KEY, epoch INTEGER NOT NULL, head INTEGER NOT NULL, digest BLOB NOT NULL
) WITHOUT ROWID;
CREATE TABLE events(
  stream BLOB NOT NULL REFERENCES streams(id), sequence INTEGER NOT NULL, epoch INTEGER NOT NULL,
  operation TEXT NOT NULL, kind INTEGER NOT NULL, schema INTEGER NOT NULL,
  payload BLOB NOT NULL, digest BLOB NOT NULL, PRIMARY KEY(stream,sequence));
CREATE TABLE operations(
  stream BLOB NOT NULL REFERENCES streams(id), operation TEXT NOT NULL, request BLOB NOT NULL,
  head INTEGER NOT NULL, events INTEGER NOT NULL, reply BLOB NOT NULL,
  PRIMARY KEY(stream,operation));
CREATE TABLE outbox(
  entry INTEGER PRIMARY KEY AUTOINCREMENT, stream BLOB NOT NULL, operation TEXT NOT NULL,
  position INTEGER NOT NULL, payload BLOB NOT NULL, delivered INTEGER NOT NULL DEFAULT 0,
  UNIQUE(stream,operation,position),
  FOREIGN KEY(stream,operation) REFERENCES operations(stream,operation));
CREATE INDEX outbox_pending ON outbox(stream,entry) WHERE delivered=0;
CREATE TRIGGER events_no_update BEFORE UPDATE ON events
  BEGIN SELECT RAISE(ABORT,'events are append-only'); END;
CREATE TRIGGER events_no_delete BEFORE DELETE ON events
  BEGIN SELECT RAISE(ABORT,'events are append-only'); END;
CREATE TRIGGER operations_no_update BEFORE UPDATE ON operations
  BEGIN SELECT RAISE(ABORT,'receipts are permanent'); END;
";

const PERMANENT: &str = "
CREATE TRIGGER operations_no_delete BEFORE DELETE ON operations
  BEGIN SELECT RAISE(ABORT,'receipts are permanent'); END;
";
