//! Local durable actor mailbox. The host authenticates senders and verifies
//! committed directory grants. Only the host may allocate a fresh stream.
//! This format is deliberately separate from journals with permanent receipts.
use crate::*;

pub(crate) const FORMAT: i64 = 0x41544301;
const SCHEMA: &str = "
CREATE TABLE routes(
 stream BLOB PRIMARY KEY REFERENCES streams(id), directory INTEGER NOT NULL,
 incarnation INTEGER NOT NULL, capacity INTEGER NOT NULL
) WITHOUT ROWID;
CREATE TABLE lanes(
 stream BLOB NOT NULL REFERENCES streams(id), sender INTEGER NOT NULL,
 session INTEGER NOT NULL, number INTEGER NOT NULL, operation TEXT NOT NULL,
 request BLOB, done INTEGER NOT NULL CHECK(done IN (0,1)),
 PRIMARY KEY(stream,sender)
) WITHOUT ROWID;
CREATE TRIGGER operations_no_delete BEFORE DELETE ON operations
 WHEN NOT EXISTS (SELECT 1 FROM lanes WHERE stream=OLD.stream
 AND operation=OLD.operation AND request IS NULL AND done=1)
 BEGIN SELECT RAISE(ABORT,'live receipt'); END;
";

/// Verified grant, distinct from the journal's local fencing counter.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Grant {
    pub directory: i64,
    pub incarnation: i64,
}

/// Within a tenant-qualified stream the authenticated sender owns one lane.
/// Session numbers increase across restarts. Each starts with number 1.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Call {
    pub sender: i64,
    pub session: i64,
    pub number: i64,
}

impl Call {
    fn key(self) -> Result<String> {
        if self.sender < 1 || self.session < 1 || self.number < 1 {
            return Err(Error::Limit);
        }
        Ok(format!("{}-{}-{}", self.sender, self.session, self.number))
    }
}

#[derive(Debug, Eq, PartialEq)]
pub enum Admission {
    Queued,
    Pending,
    Replayed(Receipt),
    /// Outcome no longer available. Never retry this key as new.
    Retired,
    /// Sender slots exhausted, or a prior call still occupies this lane.
    Busy,
    /// A sequence was skipped. No command was inserted.
    Gap,
}

/// Outbox identity includes the stream. Delivery attempts may repeat.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Dispatch {
    stream: StreamId,
    effect: Effect,
}

impl Dispatch {
    pub fn stream(&self) -> &StreamId {
        &self.stream
    }
    pub fn effect(&self) -> &Effect {
        &self.effect
    }
}

pub struct Actor {
    journal: Journal,
    stream: StreamId,
    epoch: i64,
    grant: Grant,
    head: i64,
    active: bool,
}

impl Actor {
    /// First installation only. Capacity includes retired sender identities.
    pub fn provision(
        path: impl AsRef<Path>,
        stream: StreamId,
        grant: Grant,
        capacity: u32,
    ) -> Result<Self> {
        if capacity == 0 || capacity > MAX_PAGE {
            return Err(Error::Limit);
        }
        Self::claim(path.as_ref(), stream, grant, Some(capacity))
    }

    /// A restart also requires a fresh committed directory epoch. A lost
    /// takeover reply may have fenced the old process. Obtain a newer grant.
    pub fn take_over(path: impl AsRef<Path>, stream: StreamId, grant: Grant) -> Result<Self> {
        Self::claim(path.as_ref(), stream, grant, None)
    }

    fn claim(path: &Path, stream: StreamId, grant: Grant, capacity: Option<u32>) -> Result<Self> {
        if grant.directory < 1 || grant.incarnation < 1 {
            return Err(Error::Limit);
        }
        let mut journal = Journal::open_mode(path, &[FORMAT], SCHEMA, capacity.is_some())?;
        let id = stream.encode();
        let tx = journal.write()?;
        let current = find(&tx, &id)?;
        let previous: Option<i64> = tx
            .query_row("SELECT directory FROM routes WHERE stream=?1", [&id], |r| {
                r.get(0)
            })
            .optional()?;
        let epoch = match (&current, previous, capacity) {
            (None, None, Some(_)) => 1,
            (None, None, None) => return Err(Error::UnknownStream),
            (Some(_), Some(_), Some(_)) => return Err(Error::OperationConflict),
            (Some(s), Some(last), None) if grant.directory > last => {
                s.epoch.checked_add(1).ok_or(Error::Exhausted)?
            }
            (Some(_), Some(last), None) => return Err(Error::StaleEpoch { current: last }),
            _ => return Err(Error::HistoryMismatch),
        };
        let head = install(&tx, &id, current, epoch)?;
        match capacity {
            Some(n) => tx.execute(
                "INSERT INTO routes VALUES(?1,?2,?3,?4)",
                params![id, grant.directory, grant.incarnation, n],
            )?,
            None => tx.execute(
                "UPDATE routes SET directory=?2,incarnation=?3 WHERE stream=?1",
                params![id, grant.directory, grant.incarnation],
            )?,
        };
        tx.commit().map_err(Error::OutcomeUnknown)?;
        Ok(Self {
            journal,
            stream,
            epoch,
            grant,
            head,
            active: false,
        })
    }

    /// Reconstruct into private state. On any error discard the partial
    /// state. Publish the route only after this returns the grant.
    pub fn recover(&mut self, apply: impl FnMut(Recorded) -> Result<()>) -> Result<Grant> {
        self.recover_from(|_| Ok(false), apply)
    }

    /// A rejected or unavailable snapshot falls back to full replay. The
    /// restore callback may return true only after installing the entire state.
    pub fn recover_from(
        &mut self,
        mut restore: impl FnMut(Snapshot) -> Result<bool>,
        mut apply: impl FnMut(Recorded) -> Result<()>,
    ) -> Result<Grant> {
        if self.active {
            return Err(Error::OperationConflict);
        }
        let mut at = 0;
        if let Some(image) = self.journal.snapshot(&self.stream)? {
            let sequence = image.sequence;
            if sequence <= self.head && restore(image)? {
                at = sequence;
            }
        }
        while at < self.head {
            let page = self.journal.read(&self.stream, at, 64)?;
            if page.is_empty() {
                return Err(Error::HistoryMismatch);
            }
            for item in page {
                if item.sequence > self.head {
                    return Err(Error::HistoryMismatch);
                }
                at = item.sequence;
                apply(item)?;
            }
        }
        let tx = self.journal.write()?;
        if owned(&tx, &self.stream.encode(), self.epoch)?.head != at {
            return Err(Error::HistoryMismatch);
        }
        self.active = true;
        Ok(self.grant)
    }

    /// Persist only the state of the current head. No history is discarded.
    pub fn checkpoint(&mut self, sequence: i64, schema: u32, state: Vec<u8>) -> Result<()> {
        self.ready()?;
        self.journal.save_snapshot(
            &self.stream,
            &Snapshot {
                sequence,
                epoch: self.epoch,
                schema,
                state,
            },
        )
    }

    fn ready(&self) -> Result<()> {
        if !self.active {
            return Err(Error::Reserved);
        }
        Ok(())
    }

    /// Returns only after durable insertion or a definitive existing status.
    /// Include the operation type and protocol version in canonical request bytes.
    pub fn admit(&mut self, route: Grant, call: Call, request: &[u8]) -> Result<Admission> {
        self.ready()?;
        let key = call.key()?;
        if route != self.grant {
            return Err(Error::StaleEpoch {
                current: self.grant.directory,
            });
        }
        if request.len() > MAX_ITEM {
            return Err(Error::Limit);
        }
        let id = self.stream.encode();
        let tx = self.journal.write()?;
        owned(&tx, &id, self.epoch)?;
        let lane = tx
            .query_row(
                "SELECT session,number,request,done FROM lanes WHERE stream=?1 AND sender=?2",
                params![id, call.sender],
                |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, i64>(1)?,
                        r.get::<_, Option<Vec<u8>>>(2)?,
                        r.get::<_, bool>(3)?,
                    ))
                },
            )
            .optional()?;
        if let Some((session, number, bytes, done)) = lane {
            let new = (call.session, call.number);
            if new < (session, number) {
                return Ok(Admission::Retired);
            }
            if new == (session, number) {
                let Some(original) = bytes else {
                    return Ok(Admission::Retired);
                };
                if request != original {
                    return Err(Error::OperationConflict);
                }
                if !done {
                    return Ok(Admission::Pending);
                }
                return operation(&tx, &id, &key, &chain::request(request))?
                    .map(Admission::Replayed)
                    .ok_or(Error::HistoryMismatch);
            }
            if bytes.is_some() {
                return Ok(Admission::Busy);
            }
            if (call.session == session && number.checked_add(1) != Some(call.number))
                || (call.session > session && call.number != 1)
            {
                return Ok(Admission::Gap);
            }
        } else {
            if call.number != 1 {
                return Ok(Admission::Gap);
            }
            let full: bool = tx.query_row(
                "SELECT (SELECT count(*) FROM lanes WHERE stream=?1)>=capacity
                 FROM routes WHERE stream=?1",
                [&id],
                |r| r.get(0),
            )?;
            if full {
                return Ok(Admission::Busy);
            }
        }
        tx.execute("INSERT INTO lanes VALUES(?1,?2,?3,?4,?5,?6,0)
            ON CONFLICT(stream,sender) DO UPDATE SET session=excluded.session,number=excluded.number,
            operation=excluded.operation,request=excluded.request,done=0",params![id,call.sender,call.session,call.number,key,request])?;
        tx.commit().map_err(Error::OutcomeUnknown)?;
        Ok(Admission::Queued)
    }

    /// Iterate pending work by sender. Restart at zero after reaching the end.
    pub fn next_after(&mut self, after: i64) -> Result<Option<(Call, Vec<u8>)>> {
        self.ready()?;
        let id = self.stream.encode();
        let tx = self.journal.db.transaction()?;
        owned(&tx, &id, self.epoch)?;
        Ok(tx
            .query_row(
                "SELECT sender,session,number,request FROM lanes
             WHERE stream=?1 AND done=0 AND sender>?2 ORDER BY sender LIMIT 1",
                params![id, after],
                |r| {
                    Ok((
                        Call {
                            sender: r.get(0)?,
                            session: r.get(1)?,
                            number: r.get(2)?,
                        },
                        r.get(3)?,
                    ))
                },
            )
            .optional()?)
    }

    /// Compare the observed event head and the exact admitted call. A repeated
    /// commit returns the original receipt, even if the head has since moved.
    pub fn complete(
        &mut self,
        call: Call,
        expected: i64,
        request: &[u8],
        events: &[Event],
        receipt: &[u8],
        outbox: &[Vec<u8>],
    ) -> Result<Appended> {
        self.ready()?;
        let key = call.key()?;
        let append = Append {
            epoch: self.epoch,
            expected,
            operation: &key,
            request,
            events,
            receipt,
            outbox,
        };
        check_limits(&append)?;
        let id = self.stream.encode();
        let tx = self.journal.write()?;
        owned(&tx, &id, self.epoch)?;
        let matches: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM lanes WHERE stream=?1 AND sender=?2
             AND operation=?3 AND request=?4)",
            params![id, call.sender, key, request],
            |r| r.get(0),
        )?;
        if !matches {
            return Err(Error::OperationConflict);
        }
        let result = store(&tx, &id, &append, &chain::request(request))?;
        if let Appended::Committed(_) = &result {
            if tx.execute(
                "UPDATE lanes SET done=1 WHERE stream=?1 AND sender=?2 AND done=0",
                params![id, call.sender],
            )? != 1
            {
                return Err(Error::HistoryMismatch);
            }
            tx.commit().map_err(Error::OutcomeUnknown)?;
        }
        Ok(result)
    }

    pub fn pending(&mut self, limit: u32) -> Result<Vec<Dispatch>> {
        self.ready()?;
        Ok(self
            .journal
            .pending(&self.stream, self.epoch, limit)?
            .into_iter()
            .map(|effect| Dispatch {
                stream: self.stream.clone(),
                effect,
            })
            .collect())
    }

    pub fn delivered(&mut self, dispatch: &Dispatch) -> Result<bool> {
        self.ready()?;
        if dispatch.stream != self.stream {
            return Err(Error::OperationConflict);
        }
        self.journal
            .delivered(&self.stream, self.epoch, &dispatch.effect)
    }

    /// Only after the authenticated sender has durably recorded its answer.
    /// The compact lane remains permanently. Never evict a sender watermark.
    pub fn retire(&mut self, call: Call) -> Result<bool> {
        self.ready()?;
        let key = call.key()?;
        let id = self.stream.encode();
        let tx = self.journal.write()?;
        owned(&tx, &id, self.epoch)?;
        let live = tx.execute(
            "UPDATE lanes SET request=NULL WHERE stream=?1 AND sender=?2
             AND operation=?3 AND done=1 AND request IS NOT NULL
             AND NOT EXISTS(SELECT 1 FROM outbox
                 WHERE stream=?1 AND operation=?3 AND delivered=0)",
            params![id, call.sender, key],
        )?;
        if live == 0 {
            return Ok(false);
        }
        tx.execute(
            "DELETE FROM outbox WHERE stream=?1 AND operation=?2",
            params![id, key],
        )?;
        if tx.execute(
            "DELETE FROM operations WHERE stream=?1 AND operation=?2",
            params![id, key],
        )? != 1
        {
            return Err(Error::HistoryMismatch);
        }
        tx.commit().map_err(Error::OutcomeUnknown)?;
        Ok(true)
    }
}
/// A single SQLite read snapshot. This is diagnostic information only.
/// No payloads or authority to publish are returned.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Status {
    pub route: Grant,
    pub journal_epoch: i64,
    pub event_head: i64,
    pub capacity: u32,
    pub senders: u32,
    pub queued: u32,
    pub receipts: u32,
    pub undelivered: u32,
}

impl Actor {
    pub fn status(&mut self) -> Result<Status> {
        self.ready()?;
        let id = self.stream.encode();
        let tx = self.journal.db.transaction()?;
        let head = owned(&tx, &id, self.epoch)?;
        Ok(tx.query_row(
            "SELECT capacity,
                (SELECT count(*) FROM lanes WHERE stream=?1),
                (SELECT count(*) FROM lanes WHERE stream=?1 AND done=0),
                (SELECT count(*) FROM operations WHERE stream=?1),
                (SELECT count(*) FROM outbox WHERE stream=?1 AND delivered=0)
             FROM routes WHERE stream=?1",
            [&id],
            |r| {
                Ok(Status {
                    route: self.grant,
                    journal_epoch: head.epoch,
                    event_head: head.head,
                    capacity: r.get(0)?,
                    senders: r.get(1)?,
                    queued: r.get(2)?,
                    receipts: r.get(3)?,
                    undelivered: r.get(4)?,
                })
            },
        )?)
    }
}
