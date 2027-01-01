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
        let appends: Vec<_> = parts
            .iter()
            .map(|part| Append {
                epoch: part.epoch,
                expected: part.expected,
                operation: operation_id,
                request: &[],
                events: part.events,
                receipt: part.receipt,
                outbox: part.outbox,
            })
            .collect();
        check_all(request, &appends)?;
        let owners: Vec<_> = parts.iter().map(|p| (p.stream, p.epoch)).collect();
        let (ids, request) = name(request, &owners)?;
        let tx = self.write()?;
        let heads = own_all(&tx, &ids, &owners)?;
        if let Some(receipts) = find_all(&tx, &ids, &heads, operation_id, &request)? {
            return Ok(AllAppended::Replayed(receipts));
        }
        let mut next = Vec::with_capacity(parts.len());
        for (part, (head, append)) in heads.iter().zip(&appends).enumerate() {
            next.push(advance(head, append).map_err(in_part(part))?);
        }
        let mut receipts = Vec::with_capacity(parts.len());
        for (((id, append), head), next) in ids.iter().zip(&appends).zip(&heads).zip(next) {
            receipts.push(insert(&tx, id, append, &request, head, next)?);
        }
        tx.commit().map_err(Error::OutcomeUnknown)?;
        Ok(AllAppended::Committed(receipts))
    }

    /// `resolve` for `append_all`. `owners` names the same streams, each with its epoch.
    pub fn resolve_all(
        &mut self,
        operation_id: &str,
        request: &[u8],
        owners: &[(&StreamId, i64)],
    ) -> Result<Option<Vec<Receipt>>> {
        let (ids, request) = name(request, owners)?;
        // A write transaction waits for any commit already in progress.
        let tx = self.write()?;
        let heads = own_all(&tx, &ids, owners)?;
        find_all(&tx, &ids, &heads, operation_id, &request)
    }
}

fn in_part(part: usize) -> impl Fn(Error) -> Error {
    move |error| Error::Part {
        part,
        error: Box::new(error),
    }
}

/// The limits of one append hold for the whole commit.
fn check_all(request: &[u8], appends: &[Append<'_>]) -> Result<()> {
    let (mut events, mut effects, mut bytes) = (0, 0, request.len());
    for append in appends {
        check_limits(append)?;
        events += append.events.len();
        effects += append.outbox.len();
        bytes += append.receipt.len();
        bytes += append.events.iter().map(|e| e.payload.len()).sum::<usize>();
        bytes += append.outbox.iter().map(Vec::len).sum::<usize>();
    }
    let fits = events <= MAX_EVENTS && effects <= MAX_EVENTS && bytes <= MAX_BATCH;
    (fits && request.len() <= MAX_ITEM)
        .then_some(())
        .ok_or(Error::Limit)
}

/// The stored ID of each stream, and a digest of the request that covers them all.
fn name(request: &[u8], owners: &[(&StreamId, i64)]) -> Result<(Vec<Vec<u8>>, [u8; 32])> {
    let ids: Vec<_> = owners.iter().map(|(stream, _)| stream.encode()).collect();
    let mut sorted: Vec<_> = ids.iter().map(Vec::as_slice).collect();
    sorted.sort_unstable();
    let twice = sorted.windows(2).any(|pair| pair[0] == pair[1]);
    if ids.is_empty() || ids.len() > MAX_STREAMS || twice {
        return Err(Error::Limit);
    }
    let digest = chain::request_to_all(request, &sorted);
    Ok((ids, digest))
}

fn own_all(
    tx: &Transaction<'_>,
    ids: &[Vec<u8>],
    owners: &[(&StreamId, i64)],
) -> Result<Vec<Head>> {
    let each = ids.iter().zip(owners).enumerate();
    each.map(|(part, (id, (_, epoch)))| owned(tx, id, *epoch).map_err(in_part(part)))
        .collect()
}

/// All receipts, or `None` if there is none.
fn find_all(
    tx: &Transaction<'_>,
    ids: &[Vec<u8>],
    heads: &[Head],
    operation_id: &str,
    request: &[u8; 32],
) -> Result<Option<Vec<Receipt>>> {
    let mut found = Vec::with_capacity(ids.len());
    for (part, id) in ids.iter().enumerate() {
        found.push(operation(tx, id, operation_id, request).map_err(in_part(part))?);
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
