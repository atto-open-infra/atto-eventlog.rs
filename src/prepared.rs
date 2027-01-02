//! Commits over streams that do not share a journal or a group of nodes.
//!
//! One stream is the home of the transaction. All others `prepare` first. Then the home
//! decides with its own `append`, or with `cancel`. Its receipt is the decision, and
//! receipts are permanent, so the first one holds for good. Then the others follow with
//! `commit_prepared` or `cancel`.
use crate::*;

/// Which transaction, in every stream that takes part. They all use the same request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TransactionId {
    pub operation: String,
    /// The digest of the request.
    pub request: [u8; 32],
}

impl TransactionId {
    pub fn new(operation: &str, request: &[u8]) -> Self {
        Self {
            operation: operation.into(),
            request: chain::request(request),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Decision {
    Committed,
    Cancelled,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Preparation {
    /// The change is stored but not visible. Until the decision, the stream takes no other.
    Waiting,
    /// This stream has already followed the decision.
    Decided(Decision, Receipt),
}

/// What a stream waits for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InDoubt {
    pub id: TransactionId,
    /// Where the decision is, in the words of the program that prepared it.
    pub home: Vec<u8>,
}

impl Journal {
    /// Promise a change. It is stored with its receipt and effects, and `commit_prepared`
    /// cannot fail for a reason that was there before. Checks run in the order of `append`.
    ///
    /// After this, only the decision of the home counts. The stream must not decide
    /// alone, however long it takes. A new owner of the stream finds the promise with
    /// `in_doubt`.
    pub fn prepare(
        &mut self,
        stream: &StreamId,
        append: &Append<'_>,
        home: &[u8],
    ) -> Result<Preparation> {
        check(append, home)?;
        let request = chain::request(append.request);
        let tx = self.write()?;
        let result = promise(&tx, &stream.encode(), append, &request, home)?;
        tx.commit().map_err(Error::OutcomeUnknown)?;
        Ok(result)
    }

    /// Make a promised change visible, because the home has committed. Repeating it
    /// gives the same receipt.
    pub fn commit_prepared(
        &mut self,
        stream: &StreamId,
        epoch: i64,
        id: &TransactionId,
    ) -> Result<Receipt> {
        let tx = self.write()?;
        let receipt = keep(&tx, &stream.encode(), epoch, &id.operation, &id.request)?;
        tx.commit().map_err(Error::OutcomeUnknown)?;
        Ok(receipt)
    }

    /// Cancel a transaction in this stream, for good. On its home, this is the decision,
    /// unless it has already committed: then it is an `OperationConflict`. On the
    /// others, do this only after the home has decided so. A `prepare` that comes
    /// later changes nothing.
    pub fn cancel(
        &mut self,
        stream: &StreamId,
        epoch: i64,
        id: &TransactionId,
        receipt: &[u8],
    ) -> Result<Receipt> {
        check_cancel(&id.operation, receipt)?;
        let tx = self.write()?;
        let stream = stream.encode();
        let receipt = drop_promise(&tx, &stream, epoch, &id.operation, &id.request, receipt)?;
        tx.commit().map_err(Error::OutcomeUnknown)?;
        Ok(receipt)
    }

    /// The transaction that this stream waits for. It needs no epoch.
    pub fn in_doubt(&mut self, stream: &StreamId) -> Result<Option<InDoubt>> {
        let tx = self.db.transaction()?;
        let found = promised(&tx, &stream.encode())?;
        Ok(found.map(|one| InDoubt {
            id: TransactionId {
                operation: one.operation,
                request: one.request,
            },
            home: one.home,
        }))
    }

    /// The streams of a tenant that wait for a decision, in the order of their encodings,
    /// after one of them and up to a limit. It needs no epoch.
    ///
    /// With this, a program can end transactions whose program has died. It cannot see here
    /// if that is so. A stream that waits for the same transaction for a long time is a sign.
    pub fn waiting(
        &mut self,
        tenant: &str,
        after: Option<&StreamId>,
        limit: u32,
    ) -> Result<Vec<StreamId>> {
        let prefix = StreamId::prefix(tenant);
        let from = after.map_or_else(|| prefix.clone(), StreamId::encode);
        let mut query = self.db.prepare_cached(
            "SELECT stream FROM prepared WHERE stream>?1 AND substr(stream,1,?2)=?3 ORDER BY stream LIMIT ?4",
        )?;
        let size = prefix.len() as i64;
        let found = query.query_map((from.max(prefix.clone()), size, prefix, limit), |r| {
            r.get::<_, Vec<u8>>(0)
        })?;
        found
            .map(|one| StreamId::decode(&one?).ok_or(Error::CorruptHistory { sequence: 0 }))
            .collect()
    }

    /// What the home has decided, which never changes. It needs no epoch. `None` means
    /// that it has not decided, and it may still do either. To end that, own the home
    /// and `cancel` there.
    pub fn decision(
        &mut self,
        home: &StreamId,
        id: &TransactionId,
    ) -> Result<Option<(Decision, Receipt)>> {
        let tx = self.db.transaction()?;
        let home = home.encode();
        find(&tx, &home)?.ok_or(Error::UnknownStream)?;
        decided(&tx, &home, &id.operation, &id.request)
    }
}

// The trigger also stops programs that do not know this table.
pub(crate) const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS prepared(
  stream BLOB PRIMARY KEY REFERENCES streams(id), operation TEXT NOT NULL,
  request BLOB NOT NULL, expected INTEGER NOT NULL, home BLOB NOT NULL,
  change BLOB NOT NULL, digest BLOB NOT NULL
) WITHOUT ROWID;
CREATE TRIGGER IF NOT EXISTS prepared_streams_wait BEFORE UPDATE OF head ON streams
  WHEN NEW.head<>OLD.head AND EXISTS(SELECT 1 FROM prepared WHERE stream=NEW.id)
  BEGIN SELECT RAISE(ABORT,'the stream waits for a transaction'); END;
";

pub(crate) fn check(append: &Append<'_>, home: &[u8]) -> Result<()> {
    check_limits(append)?;
    (home.len() <= MAX_ITEM).then_some(()).ok_or(Error::Limit)
}

pub(crate) fn check_cancel(operation: &str, receipt: &[u8]) -> Result<()> {
    check_limits(&Append {
        epoch: 0,
        expected: 0,
        operation,
        request: &[],
        events: &[],
        receipt,
        outbox: &[],
    })
}

/// `Reserved` if the stream waits for a transaction.
pub(crate) fn free(tx: &Transaction<'_>, id: &[u8]) -> Result<()> {
    let mut select = tx.prepare_cached("SELECT 1 FROM prepared WHERE stream=?1")?;
    match select.exists([id])? {
        true => Err(Error::Reserved),
        false => Ok(()),
    }
}

pub(crate) fn promise(
    tx: &Transaction<'_>,
    id: &[u8],
    append: &Append<'_>,
    request: &[u8; 32],
    home: &[u8],
) -> Result<Preparation> {
    let current = owned(tx, id, append.epoch)?;
    if let Some((decision, receipt)) = decided(tx, id, append.operation, request)? {
        return Ok(Preparation::Decided(decision, receipt));
    }
    match promised(tx, id)? {
        Some(one) if one.operation != append.operation => return Err(Error::Reserved),
        Some(one) if one.request != *request => return Err(Error::OperationConflict),
        Some(_) => return Ok(Preparation::Waiting),
        None => {}
    }
    advance(&current, append)?;
    let change = command::change(append);
    let digest = chain::promise(
        id,
        append.operation,
        request,
        append.expected,
        home,
        &change,
    );
    tx.prepare_cached(
        "INSERT INTO prepared(stream,operation,request,expected,home,change,digest)
         VALUES(?1,?2,?3,?4,?5,?6,?7)",
    )?
    .execute(params![
        id,
        append.operation,
        request,
        append.expected,
        home,
        change,
        digest
    ])?;
    Ok(Preparation::Waiting)
}

pub(crate) fn keep(
    tx: &Transaction<'_>,
    id: &[u8],
    epoch: i64,
    operation: &str,
    request: &[u8; 32],
) -> Result<Receipt> {
    let current = owned(tx, id, epoch)?;
    match decided(tx, id, operation, request)? {
        Some((Decision::Committed, receipt)) => return Ok(receipt),
        Some((Decision::Cancelled, _)) => return Err(Error::OperationConflict),
        None => {}
    }
    let Some(one) = promised(tx, id)?.filter(|one| one.operation == operation) else {
        return Err(Error::NotPrepared);
    };
    if one.request != *request {
        return Err(Error::OperationConflict);
    }
    let sequence = current.head;
    let change = command::read_change(&one.change).ok_or(Error::CorruptHistory { sequence })?;
    let (receipt, events, outbox) = change;
    let append = Append {
        epoch,
        expected: one.expected,
        operation,
        request: &[],
        events: &events,
        receipt,
        outbox: &outbox,
    };
    // Nothing else could move the head.
    let head = advance(&current, &append).map_err(|_| Error::CorruptHistory { sequence })?;
    tx.prepare_cached("DELETE FROM prepared WHERE stream=?1")?
        .execute([id])?;
    insert(tx, id, &append, request, &current, head)
}

pub(crate) fn drop_promise(
    tx: &Transaction<'_>,
    id: &[u8],
    epoch: i64,
    operation: &str,
    request: &[u8; 32],
    receipt: &[u8],
) -> Result<Receipt> {
    let current = owned(tx, id, epoch)?;
    match decided(tx, id, operation, request)? {
        Some((Decision::Cancelled, receipt)) => return Ok(receipt),
        Some((Decision::Committed, _)) => return Err(Error::OperationConflict),
        None => {}
    }
    if let Some(one) = promised(tx, id)?.filter(|one| one.operation == operation) {
        if one.request != *request {
            return Err(Error::OperationConflict);
        }
        tx.prepare_cached("DELETE FROM prepared WHERE stream=?1")?
            .execute([id])?;
    }
    let append = Append {
        epoch,
        expected: current.head,
        operation,
        request: &[],
        events: &[],
        receipt,
        outbox: &[],
    };
    let request = chain::cancelled(request);
    insert(tx, id, &append, &request, &current, current.head)
}

fn decided(
    tx: &Transaction<'_>,
    id: &[u8],
    name: &str,
    request: &[u8; 32],
) -> Result<Option<(Decision, Receipt)>> {
    match operation(tx, id, name, request) {
        Err(Error::OperationConflict) => {
            let found = operation(tx, id, name, &chain::cancelled(request))?;
            Ok(found.map(|receipt| (Decision::Cancelled, receipt)))
        }
        found => Ok(found?.map(|receipt| (Decision::Committed, receipt))),
    }
}

struct Promised {
    operation: String,
    request: [u8; 32],
    expected: i64,
    home: Vec<u8>,
    change: Vec<u8>,
}

fn promised(tx: &Transaction<'_>, id: &[u8]) -> Result<Option<Promised>> {
    let found: Option<(Promised, [u8; 32])> = tx
        .prepare_cached(
            "SELECT operation,request,expected,home,change,digest FROM prepared WHERE stream=?1",
        )?
        .query_row([id], |r| {
            let one = Promised {
                operation: r.get(0)?,
                request: r.get(1)?,
                expected: r.get(2)?,
                home: r.get(3)?,
                change: r.get(4)?,
            };
            Ok((one, r.get(5)?))
        })
        .optional()?;
    let Some((one, stored)) = found else {
        return Ok(None);
    };
    let Promised {
        operation,
        request,
        expected,
        home,
        change,
    } = &one;
    if chain::promise(id, operation, request, *expected, home, change) != stored {
        let sequence = *expected;
        return Err(Error::CorruptHistory { sequence });
    }
    Ok(Some(one))
}
