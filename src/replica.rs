//! One replica of a journal that a consensus log keeps in step. This file
//! knows log indexes and nothing else about consensus.
//!
//! The history is kept twice: as events, and as the ordered commands that
//! produced them. Old commands are compressed, see `pieces`. A replica that fell behind the log rebuilds from the
//! commands of another one, and checks them against a committed digest.
use crate::command::{decode, Command, LEVEL};
use crate::*;

pub(crate) const FORMAT: i64 = 2;
const IMAGE: usize = 41;

/// What one committed command did.
#[derive(Debug)]
pub enum Outcome {
    /// The caller owns the stream. `epoch` is the log index of this command.
    Acquired {
        epoch: i64,
        head: i64,
    },
    Appended(Appended),
    AllAppended(AllAppended),
    Prepared(Preparation),
    /// The stream followed the decision, now or earlier.
    Followed(Receipt),
    Delivered(bool),
    SnapshotSaved,
    /// The group should now be like that. It may take a while until it is.
    MembersChanged,
    /// It changed nothing, on every replica alike.
    Refused(Error),
}

pub struct Replica {
    journal: Journal,
    group: String,
    applied: u64,
    digest: [u8; 32],
    level: u32,
    /// Where `pack` last found too little to do, and for which numbers.
    checked: Option<(u64, u64, u32)>,
}

impl Replica {
    /// Open or create a replica of `group`. A file belongs to one group for
    /// good, and `Journal::open` refuses it, so nothing can write around the log.
    pub fn open(path: impl AsRef<Path>, group: &str) -> Result<Self> {
        let mut journal = Journal::open_as(path.as_ref(), &[FORMAT, pieces::PACKED], SCHEMA)?;
        // Bind the group, tip and command level to one snapshot. Scanning
        // levels and updating "seen" must not straddle another writer.
        let tx = journal.write()?;
        tx.execute(
            "INSERT OR IGNORE INTO replica VALUES(1,?1,0,?2)",
            params![group, chain::group(group)],
        )?;
        // Also added to files from before members could change.
        tx.execute_batch(members::SCHEMA)?;
        let (owner, applied, digest): (String, u64, [u8; 32]) =
            tx.query_row("SELECT name,applied,digest FROM replica", [], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })?;
        if owner != group {
            return Err(Error::Format);
        }
        // At most 64 MiB of memory, instead of 2. A node that joins runs every command
        // again, over all streams, and reads the same pages many times.
        tx.execute_batch("PRAGMA cache_size=-65536")?;
        let level = find_level(&tx)?;
        if level > LEVEL {
            return Err(Error::TooOld { level });
        }
        tx.commit()?;
        Ok(Self {
            journal,
            group: owner,
            applied,
            digest,
            level,
            checked: None,
        })
    }

    /// The highest `command::level` in the history here. Every node of the group
    /// needs at least this, now and later.
    pub fn level(&self) -> u32 {
        self.level
    }

    /// The last log index whose effect is stored here.
    pub fn applied(&self) -> u64 {
        self.applied
    }

    /// Apply committed log entries, in order and without gaps, in one
    /// transaction. An empty entry only moves the index.
    /// After an error, drop this replica and open it again.
    ///
    /// This does not wait for the disk. After a power loss the replica may be
    /// at an earlier index, whole and consistent, and must be given the later
    /// entries again. So the log may drop an entry only after `sync`.
    pub fn apply(&mut self, entries: &[(u64, Vec<u8>)]) -> Result<Vec<Outcome>> {
        self.journal.db.execute_batch("PRAGMA synchronous=NORMAL")?;
        let result = self.apply_lazily(entries);
        self.journal.db.execute_batch("PRAGMA synchronous=FULL")?;
        result
    }

    /// Make everything applied so far survive a power loss. False means that
    /// another reader of the file was in the way: try again later.
    pub fn sync(&mut self) -> Result<bool> {
        // An empty or repeated write would not do: SQLite skips its sync.
        let (busy, written, copied): (i64, i64, i64) =
            self.journal
                .db
                .query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?))
                })?;
        // SQLite reports (-1, -1) when no WAL checkpoint was possible.
        if written < 0 || copied < 0 {
            return Ok(false);
        }
        Ok(busy == 0 && written == copied)
    }

    /// Compress the `count` oldest commands that are not compressed yet, if at least
    /// `keep` newer ones stay as they are. False means that there is nothing to do.
    /// The history and everything that is read from it stay the same.
    ///
    /// Like `apply`, this does not wait for the disk. Versions of this program from
    /// before it refuse the file afterwards. After an error, drop this replica.
    pub fn pack(&mut self, keep: u64, count: u32) -> Result<bool> {
        // It looks again after `count` more entries.
        let soon = |(at, k, c)| (k, c) == (keep, count) && self.applied < at + u64::from(count);
        if self.checked.is_some_and(soon) {
            return Ok(false);
        }
        self.journal.db.execute_batch("PRAGMA synchronous=NORMAL")?;
        let result = self.pack_lazily(keep, count);
        self.journal.db.execute_batch("PRAGMA synchronous=FULL")?;
        self.checked = match result {
            Ok(false) => Some((self.applied, keep, count)),
            _ => None,
        };
        result
    }

    fn pack_lazily(&mut self, keep: u64, count: u32) -> Result<bool> {
        let tx = self.journal.write()?;
        check_tip(&tx, &self.group, self.applied, &self.digest)?;
        let packed = pieces::pack(&tx, &self.group, keep, count)?;
        tx.commit().map_err(Error::OutcomeUnknown)?;
        Ok(packed)
    }

    /// Compress all old commands except the newest `keep`, and give the free space in
    /// the file back. `Storage` means that another process has the file open, or that
    /// the disk is too full: this can need twice the size of the file while it runs.
    /// The content is whole in every case, also after a power loss.
    pub fn shrink(mut self, keep: u64, count: u32) -> Result<()> {
        // Without its write-ahead log, the file must be open here only. So find out
        // before any work whether it is. `open` turns the log on again.
        self.mode("DELETE")?;
        self.mode("WAL")?;
        while self.pack(keep, count)? {}
        self.mode("DELETE")?;
        Ok(self.journal.db.execute_batch("VACUUM")?)
    }

    fn mode(&self, name: &str) -> Result<()> {
        let sql = format!("PRAGMA journal_mode={name}");
        let now: String = self.journal.db.query_row(&sql, [], |r| r.get(0))?;
        match now.eq_ignore_ascii_case(name) {
            true => Ok(()),
            false => Err(Error::Format),
        }
    }

    fn apply_lazily(&mut self, entries: &[(u64, Vec<u8>)]) -> Result<Vec<Outcome>> {
        let tx = self.journal.write()?;
        check_tip(&tx, &self.group, self.applied, &self.digest)?;
        let (mut applied, mut digest, mut level) = (self.applied, self.digest, self.level);
        let mut outcomes = Vec::with_capacity(entries.len());
        for (index, command) in entries {
            if *index != applied + 1 {
                return Err(Error::Gap { applied });
            }
            outcomes.push(run(&tx, *index, command, &mut digest, &mut level)?);
            applied = *index;
        }
        save(tx, applied, &digest, level)?;
        (self.applied, self.digest, self.level) = (applied, digest, level);
        Ok(outcomes.into_iter().flatten().collect())
    }

    /// The checkpoint for a compacted log: which index, and the digest of
    /// every command up to it. It does not contain the history.
    pub fn image(&self) -> Vec<u8> {
        image(self.applied, &self.digest)
    }

    /// The first command of a group that was restored from a backup, at an index
    /// far after the last one.
    pub(crate) fn begin_again(&mut self, index: u64) -> Result<()> {
        if index <= self.applied {
            return Err(Error::Gap {
                applied: self.applied,
            });
        }
        let tx = self.journal.write()?;
        check_tip(&tx, &self.group, self.applied, &self.digest)?;
        let (mut digest, mut level) = (self.digest, self.level);
        let command = crate::command::restored();
        run(&tx, index, &command, &mut digest, &mut level)?;
        save(tx, index, &digest, level)?;
        (self.applied, self.digest, self.level) = (index, digest, level);
        Ok(())
    }

    /// True if this replica has the image's history, false if it is behind.
    /// `HistoryMismatch` means the two disagree, and this replica must stop.
    pub fn covers(&mut self, image: &[u8]) -> Result<bool> {
        let (index, digest) = open_image(image).ok_or(Error::HistoryMismatch)?;
        if index > self.applied {
            return Ok(false);
        }
        if pieces::digest_at(&self.journal.db, &self.group, index)? != digest {
            return Err(Error::HistoryMismatch);
        }
        Ok(true)
    }

    /// Commands after `after` and up to `through`, for a replica that is behind.
    pub fn history(&self, after: u64, through: u64) -> Result<Vec<(u64, Vec<u8>)>> {
        if through > self.applied {
            return Err(Error::Gap {
                applied: self.applied,
            });
        }
        pieces::read(&self.journal.db, &self.group, after, through)
    }

    /// Replay another replica's commands up to `image`. `next(after,
    /// through)` returns the following page of `history`, and an empty page ends it. All of it is stored,
    /// or none of it if the digest differs or a page fails.
    ///
    /// Call this before the consensus layer accepts the checkpoint. Accepting
    /// it first would count this replica as a copy of history it does not have.
    pub fn catch_up(
        &mut self,
        image: &[u8],
        mut next: impl FnMut(u64, u64) -> Result<Vec<(u64, Vec<u8>)>>,
    ) -> Result<()> {
        if self.covers(image)? {
            return Ok(());
        }
        let (target, expected) = open_image(image).ok_or(Error::HistoryMismatch)?;
        let tx = self.journal.write()?;
        check_tip(&tx, &self.group, self.applied, &self.digest)?;
        let (mut last, mut digest, mut level) = (self.applied, self.digest, self.level);
        loop {
            let page = next(last, target)?;
            if page.is_empty() {
                break;
            }
            for (index, command) in page {
                if index <= last || index > target || command.is_empty() {
                    return Err(Error::HistoryMismatch);
                }
                run(&tx, index, &command, &mut digest, &mut level)?;
                last = index;
            }
        }
        if digest != expected {
            return Err(Error::HistoryMismatch);
        }
        save(tx, target, &digest, level)?;
        (self.applied, self.digest, self.level) = (target, digest, level);
        Ok(())
    }

    /// The receipt of an operation, if it is stored here. `None` does not mean
    /// it failed: a proposal may still commit. Submit it again under the same
    /// ID, never under a new one.
    pub fn receipt(
        &mut self,
        stream: &StreamId,
        epoch: i64,
        operation: &str,
        request: &[u8],
    ) -> Result<Option<Receipt>> {
        self.journal.resolve(stream, epoch, operation, request)
    }

    /// The stream's current epoch, or 0 if it never had an owner.
    pub fn epoch(&self, stream: &StreamId) -> Result<i64> {
        Ok(self
            .journal
            .db
            .query_row(
                "SELECT epoch FROM streams WHERE id=?1",
                [stream.encode()],
                |r| r.get(0),
            )
            .optional()?
            .unwrap_or(0))
    }

    /// The nodes that the group should have, as of the last applied command.
    pub fn members(&self) -> Result<Members> {
        members::read(&self.journal.db)
    }

    /// See `Journal::read`. This replica may be behind. A new owner reads
    /// after its own `Acquired`, which puts all earlier events here.
    pub fn read(&mut self, stream: &StreamId, after: i64, limit: u32) -> Result<Vec<Recorded>> {
        self.journal.read(stream, after, limit)
    }

    /// See `Journal::in_doubt`.
    pub fn in_doubt(&mut self, stream: &StreamId) -> Result<Option<InDoubt>> {
        self.journal.in_doubt(stream)
    }

    /// See `Journal::waiting`. This replica may be behind.
    pub fn waiting(
        &mut self,
        tenant: &str,
        after: Option<&StreamId>,
        limit: u32,
    ) -> Result<Vec<StreamId>> {
        self.journal.waiting(tenant, after, limit)
    }

    /// See `Journal::decision`.
    pub fn decision(
        &mut self,
        home: &StreamId,
        id: &TransactionId,
    ) -> Result<Option<(Decision, Receipt)>> {
        self.journal.decision(home, id)
    }

    /// See `Journal::snapshot`.
    pub fn snapshot(&mut self, stream: &StreamId) -> Result<Option<Snapshot>> {
        self.journal.snapshot(stream)
    }

    /// See `Journal::pending`.
    pub fn pending(&mut self, stream: &StreamId, epoch: i64, limit: u32) -> Result<Vec<Effect>> {
        self.journal.pending(stream, epoch, limit)
    }

    /// See `Journal::pending_after`.
    pub fn pending_after(
        &mut self,
        stream: &StreamId,
        epoch: i64,
        skip: u32,
        limit: u32,
    ) -> Result<Vec<Effect>> {
        self.journal.pending_after(stream, epoch, skip, limit)
    }
}

pub(crate) fn image(index: u64, digest: &[u8; 32]) -> Vec<u8> {
    let mut out = vec![1];
    out.extend(index.to_be_bytes());
    out.extend(digest);
    out
}

/// Whether a consensus checkpoint has the right form for its index.
pub fn check_image(index: u64, image: &[u8]) -> bool {
    open_image(image).is_some_and(|(found, _)| found == index)
}

fn open_image(image: &[u8]) -> Option<(u64, [u8; 32])> {
    if image.len() != IMAGE || image[0] != 1 {
        return None;
    }
    let index = u64::from_be_bytes(image[1..9].try_into().ok()?);
    Some((index, image[9..].try_into().ok()?))
}

/// Record and execute one command. `None` is an empty entry. An error means
/// the storage failed or the command is unknown, and nothing may be saved.
fn run(
    tx: &Transaction<'_>,
    index: u64,
    bytes: &[u8],
    digest: &mut [u8; 32],
    level: &mut u32,
) -> Result<Option<Outcome>> {
    if bytes.is_empty() {
        return Ok(None);
    }
    *digest = chain::commit(digest, index, bytes);
    tx.prepare_cached("INSERT INTO commits VALUES(?1,?2,?3)")?
        .execute(params![index, bytes, *digest])?;
    // Guessing here would make this replica differ from an upgraded one.
    let command = decode(bytes).ok_or(Error::UnknownCommand { index })?;
    *level = crate::command::level(bytes)
        .max(Some(*level))
        .unwrap_or(*level);
    match execute(tx, index, command) {
        Ok(outcome) => Ok(Some(outcome)),
        Err(refusal) if refuses(&refusal) => Ok(Some(Outcome::Refused(refusal))),
        Err(failure) => Err(failure),
    }
}

/// Whether this is an answer that every replica gives, and not a failure of this one.
fn refuses(error: &Error) -> bool {
    match error {
        Error::StaleEpoch { .. }
        | Error::UnknownStream
        | Error::SequenceConflict { .. }
        | Error::OperationConflict
        | Error::Exhausted
        | Error::Reserved
        | Error::NotPrepared
        | Error::Members => true,
        Error::Part { error, .. } => refuses(error),
        _ => false,
    }
}

fn execute(tx: &Transaction<'_>, index: u64, command: Command<'_>) -> Result<Outcome> {
    match command {
        Command::Acquire { stream, expected } => {
            let current = find(tx, stream)?;
            let epoch = current.as_ref().map_or(0, |s| s.epoch);
            if epoch != expected {
                return Err(Error::StaleEpoch { current: epoch });
            }
            let epoch = i64::try_from(index).map_err(|_| Error::Exhausted)?;
            let head = install(tx, stream, current, epoch)?;
            Ok(Outcome::Acquired { epoch, head })
        }
        Command::Append {
            stream,
            epoch,
            expected,
            operation,
            request,
            receipt,
            events,
            outbox,
        } => {
            let append = Append {
                epoch,
                expected,
                operation,
                request: &[],
                events: &events,
                receipt,
                outbox: &outbox,
            };
            store(tx, stream, &append, &request).map(Outcome::Appended)
        }
        Command::AppendAll {
            operation,
            request,
            parts,
        } => {
            let appends: Vec<_> = parts.iter().map(|part| part.append(operation)).collect();
            let ids: Vec<_> = parts.iter().map(|part| part.stream).collect();
            let request = several::name(&request, &ids)?;
            match several::store_all(tx, &ids, operation, &appends, &request) {
                // An owner can cause this with an `append` that claims to be the same
                // request. That must not stop the replicas.
                Err(Error::Part { part, error })
                    if matches!(*error, Error::CorruptHistory { .. }) =>
                {
                    let error = Box::new(Error::OperationConflict);
                    Err(Error::Part { part, error })
                }
                other => other.map(Outcome::AllAppended),
            }
        }
        Command::Prepare {
            operation,
            request,
            home,
            part,
        } => {
            let append = part.append(operation);
            prepared::promise(tx, part.stream, &append, &request, home).map(Outcome::Prepared)
        }
        Command::Commit {
            stream,
            epoch,
            operation,
            request,
        } => prepared::keep(tx, stream, epoch, operation, &request).map(Outcome::Followed),
        Command::Cancel {
            stream,
            epoch,
            operation,
            request,
            receipt,
        } => prepared::drop_promise(tx, stream, epoch, operation, &request, receipt)
            .map(Outcome::Followed),
        Command::Delivered {
            stream,
            epoch,
            operation,
            position,
        } => confirm(tx, stream, epoch, operation, position).map(Outcome::Delivered),
        Command::Snapshot { stream, snapshot } => {
            snapshot::save(tx, stream, &snapshot).map(|()| Outcome::SnapshotSaved)
        }
        Command::Members { add, remove } => {
            members::change(tx, add, remove).map(|()| Outcome::MembersChanged)
        }
        Command::Restored => {
            // Whoever owned a stream before must take it again and read it again.
            tx.execute("UPDATE streams SET epoch=?1", [index])?;
            members::reset(tx)?;
            Ok(Outcome::MembersChanged)
        }
    }
}

/// Read the level, and look at commands that a version without levels applied.
/// Such a version leaves the table alone if it runs in between.
fn find_level(db: &Connection) -> Result<u32> {
    db.execute_batch(
        "CREATE TABLE IF NOT EXISTS level(
           k INTEGER PRIMARY KEY CHECK(k=1), level INTEGER NOT NULL, seen INTEGER NOT NULL);
         INSERT OR IGNORE INTO level VALUES(1,1,0);",
    )?;
    let (mut level, seen): (u32, u64) = db.query_row("SELECT level,seen FROM level", [], |r| {
        Ok((r.get(0)?, r.get(1)?))
    })?;
    // The first two bytes are the version and the kind of command.
    let mut select = db.prepare(
        "SELECT MIN(idx),command FROM commits WHERE idx>?1 GROUP BY substr(command,1,2)",
    )?;
    let mut rows = select.query([seen])?;
    while let Some(row) = rows.next()? {
        let (index, command): (u64, Vec<u8>) = (row.get(0)?, row.get(1)?);
        let one = crate::command::level(&command).ok_or(Error::UnknownCommand { index })?;
        level = level.max(one);
    }
    drop(rows);
    db.execute(
        "UPDATE level SET level=?1,seen=(SELECT applied FROM replica)",
        [level],
    )?;
    Ok(level)
}

// BEGIN IMMEDIATE already holds the writer slot. A different handle may
// have advanced the file since open, including through empty Raft entries
// which have no row in commits and do not change the digest.
fn check_tip(tx: &Transaction<'_>, group: &str, applied: u64, digest: &[u8; 32]) -> Result<()> {
    let current: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM replica
         WHERE k=1 AND name=?1 AND applied=?2 AND digest=?3)",
        params![group, applied, digest],
        |r| r.get(0),
    )?;
    if !current {
        return Err(Error::HistoryMismatch);
    }
    Ok(())
}

fn save(tx: Transaction<'_>, applied: u64, digest: &[u8; 32], level: u32) -> Result<()> {
    tx.execute(
        "UPDATE replica SET applied=?1,digest=?2",
        params![applied, digest],
    )?;
    tx.prepare_cached("UPDATE level SET level=?1 WHERE level<?1")?
        .execute([level])?;
    tx.commit().map_err(Error::OutcomeUnknown)
}

const SCHEMA: &str = "
CREATE TABLE replica(
  k INTEGER PRIMARY KEY CHECK(k=1), name TEXT NOT NULL,
  applied INTEGER NOT NULL, digest BLOB NOT NULL);
CREATE TABLE commits(idx INTEGER PRIMARY KEY, command BLOB NOT NULL, digest BLOB NOT NULL);
CREATE TRIGGER commits_no_update BEFORE UPDATE ON commits
  BEGIN SELECT RAISE(ABORT,'commits are append-only'); END;
CREATE TRIGGER commits_no_delete BEFORE DELETE ON commits
  BEGIN SELECT RAISE(ABORT,'commits are append-only'); END;
";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn absent_wal_does_not_prove_a_checkpoint() {
        let dir = tempfile::tempdir().unwrap();
        let mut replica = Replica::open(dir.path().join("r"), "g").unwrap();
        replica.apply(&[(1, vec![])]).unwrap();
        assert!(replica.sync().unwrap());
        replica.mode("DELETE").unwrap();
        assert!(!replica.sync().unwrap());
        replica.mode("WAL").unwrap();
        replica.apply(&[(2, vec![])]).unwrap();
        assert!(replica.sync().unwrap());
    }
}
