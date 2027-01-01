//! One commit for several streams of a journal: all of them change, or none does.
use crate::*;

/// Streams in one commit.
pub const MAX_STREAMS: usize = 64;

/// What one commit does to one of its streams. The fields mean the same as in `Append`.
#[derive(Clone, Copy, Debug)]
pub struct Part<'a> {
    pub stream: &'a StreamId,
    pub epoch: i64,
    pub expected: i64,
    pub events: &'a [Event],
    pub receipt: &'a [u8],
    pub outbox: &'a [Vec<u8>],
}

impl<'a> Part<'a> {
    pub(crate) fn append(&self, operation: &'a str) -> Append<'a> {
        Append {
            epoch: self.epoch,
            expected: self.expected,
            operation,
            request: &[],
            events: self.events,
            receipt: self.receipt,
            outbox: self.outbox,
        }
    }
}

/// One receipt for each part, in the order of the parts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AllAppended {
    Committed(Vec<Receipt>),
    /// An exact retry. Nothing was written.
    Replayed(Vec<Receipt>),
}

impl AllAppended {
    pub fn receipts(&self) -> &[Receipt] {
        match self {
            Self::Committed(r) | Self::Replayed(r) => r,
        }
    }
}

impl Journal {
    /// Commit one command that changes several streams, or nothing at all. The caller
    /// must own all of them. To refuse the command for good, give no part any events.
    ///
    /// The operation ID belongs to this request and to exactly these streams, in any
    /// order. With another request or other streams it is an `OperationConflict`.
    /// Checks run in the order of `append`, each for all parts before the next one.
    /// `Error::Part` says which part was refused.
    pub fn append_all(
        &mut self,
        operation_id: &str,
        request: &[u8],
        parts: &[Part<'_>],
    ) -> Result<AllAppended> {
        let appends: Vec<_> = parts.iter().map(|part| part.append(operation_id)).collect();
        check_all(request.len(), &appends)?;
        let ids: Vec<_> = parts.iter().map(|part| part.stream.encode()).collect();
        let request = name(&chain::request(request), &ids)?;
        let tx = self.write()?;
        let result = store_all(&tx, &ids, operation_id, &appends, &request)?;
        if matches!(result, AllAppended::Committed(_)) {
            tx.commit().map_err(Error::OutcomeUnknown)?;
        }
        Ok(result)
    }

    /// `resolve` for `append_all`. `owners` names the same streams, each with its epoch.
    pub fn resolve_all(
        &mut self,
        operation_id: &str,
        request: &[u8],
        owners: &[(&StreamId, i64)],
    ) -> Result<Option<Vec<Receipt>>> {
        let ids: Vec<_> = owners.iter().map(|(stream, _)| stream.encode()).collect();
        let request = name(&chain::request(request), &ids)?;
        // A write transaction waits for any commit already in progress.
        let tx = self.write()?;
        let heads = own_all(&tx, &ids, owners.iter().map(|(_, epoch)| *epoch))?;
        find_all(&tx, &ids, &heads, operation_id, &request)
    }
}

fn in_part(part: usize) -> impl Fn(Error) -> Error {
    move |error| Error::Part {
        part,
        error: Box::new(error),
    }
}

/// Write one command for all its streams. A refusal happens before the first write.
pub(crate) fn store_all(
    tx: &Transaction<'_>,
    ids: &[impl AsRef<[u8]>],
    operation_id: &str,
    appends: &[Append<'_>],
    request: &[u8; 32],
) -> Result<AllAppended> {
    let heads = own_all(tx, ids, appends.iter().map(|append| append.epoch))?;
    if let Some(receipts) = find_all(tx, ids, &heads, operation_id, request)? {
        return Ok(AllAppended::Replayed(receipts));
    }
    let mut next = Vec::with_capacity(ids.len());
    for (part, (head, append)) in heads.iter().zip(appends).enumerate() {
        prepared::free(tx, ids[part].as_ref()).map_err(in_part(part))?;
        next.push(advance(head, append).map_err(in_part(part))?);
    }
    let mut receipts = Vec::with_capacity(ids.len());
    for (((id, append), head), next) in ids.iter().zip(appends).zip(&heads).zip(next) {
        receipts.push(insert(tx, id.as_ref(), append, request, head, next)?);
    }
    Ok(AllAppended::Committed(receipts))
}

/// The limits of one append hold for the whole commit.
pub(crate) fn check_all(request: usize, appends: &[Append<'_>]) -> Result<()> {
    let (mut events, mut effects, mut bytes) = (0, 0, request);
    for append in appends {
        check_limits(append)?;
        events += append.events.len();
        effects += append.outbox.len();
        bytes += append.receipt.len();
        bytes += append.events.iter().map(|e| e.payload.len()).sum::<usize>();
        bytes += append.outbox.iter().map(Vec::len).sum::<usize>();
    }
    let fits = events <= MAX_EVENTS && effects <= MAX_EVENTS && bytes <= MAX_BATCH;
    (fits && request <= MAX_ITEM)
        .then_some(())
        .ok_or(Error::Limit)
}

/// A digest of the request that covers all streams, which must be different ones.
pub(crate) fn name(request: &[u8; 32], ids: &[impl AsRef<[u8]>]) -> Result<[u8; 32]> {
    let mut sorted: Vec<_> = ids.iter().map(|id| id.as_ref()).collect();
    sorted.sort_unstable();
    let twice = sorted.windows(2).any(|pair| pair[0] == pair[1]);
    if ids.is_empty() || ids.len() > MAX_STREAMS || twice {
        return Err(Error::Limit);
    }
    Ok(chain::request_to_all(request, &sorted))
}

fn own_all(
    tx: &Transaction<'_>,
    ids: &[impl AsRef<[u8]>],
    epochs: impl Iterator<Item = i64>,
) -> Result<Vec<Head>> {
    let each = ids.iter().zip(epochs).enumerate();
    each.map(|(part, (id, epoch))| owned(tx, id.as_ref(), epoch).map_err(in_part(part)))
        .collect()
}

/// All receipts, or `None` if there is none.
fn find_all(
    tx: &Transaction<'_>,
    ids: &[impl AsRef<[u8]>],
    heads: &[Head],
    operation_id: &str,
    request: &[u8; 32],
) -> Result<Option<Vec<Receipt>>> {
    let mut found = Vec::with_capacity(ids.len());
    for (part, id) in ids.iter().enumerate() {
        found.push(operation(tx, id.as_ref(), operation_id, request).map_err(in_part(part))?);
    }
    if found.iter().all(Option::is_none) {
        return Ok(None);
    }
    // They were stored together, and the digest names all streams. So one that is
    // missing was lost.
    if let Some(part) = found.iter().position(Option::is_none) {
        let sequence = heads[part].head;
        return Err(in_part(part)(Error::CorruptHistory { sequence }));
    }
    Ok(Some(found.into_iter().flatten().collect()))
}
