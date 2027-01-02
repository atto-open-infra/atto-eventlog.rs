//! The functions of `include/atto_eventlog.h`. That file says what they do.
#![allow(clippy::missing_safety_doc)] // The header has the rules for callers.
mod config;

use atto_eventlog::{
    AllAppended, Append, Appended, Decision, Effect, Error as Refusal, Event, Part, Preparation,
    Receipt, Snapshot, StreamId, TransactionId,
};
use atto_eventlog_net::{Client, Error, Stream};
use std::collections::BTreeMap;
use std::ffi::{c_char, CStr, CString, OsStr};
use std::os::unix::ffi::OsStrExt;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::Path;
use std::time::{Duration, Instant};

/// For calls that are not needed for correctness, so that they hold up nobody.
const BRIEF: Duration = Duration::from_secs(2);
const EVENTS: u32 = 1024;
const EFFECTS: u32 = 256;

pub const OK: i32 = 0;
pub const STALE: i32 = 1;
pub const CONFLICT: i32 = 2;
pub const MOVED: i32 = 3;
pub const TOO_LARGE: i32 = 4;
pub const CORRUPT: i32 = 5;
pub const HELD: i32 = 6;
pub const UNKNOWN: i32 = 7;
pub const UNAVAILABLE: i32 = 8;
pub const FORBIDDEN: i32 = 9;
pub const OUTDATED: i32 = 10;
pub const NOT_FOUND: i32 = 11;
pub const INVALID: i32 = 12;
pub const FAILED: i32 = 13;
pub const RESERVED: i32 = 14;
pub const NOT_PREPARED: i32 = 15;

pub const UNDECIDED: i32 = 0;
pub const COMMITTED: i32 = 1;
pub const CANCELLED: i32 = 2;

#[repr(C)]
#[derive(Clone, Copy)]
pub struct Bytes {
    pub data: *const u8,
    pub size: usize,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct CEvent {
    pub kind: u32,
    pub schema: u32,
    pub payload: Bytes,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct CEffect {
    pub operation: Bytes,
    pub position: i64,
    pub payload: Bytes,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct CReceipt {
    pub head: i64,
    pub reply: Bytes,
    pub replayed: i32,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct CPart {
    pub stream: Bytes,
    pub epoch: i64,
    pub expected: i64,
    pub events: *const CEvent,
    pub event_count: usize,
    pub reply: Bytes,
    pub outbox: *const Bytes,
    pub outbox_count: usize,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct CTransaction {
    pub operation: Bytes,
    pub request: [u8; 32],
}

/// A stream that this handle owns, and when to say so again.
struct Owned {
    epoch: i64,
    due: Instant,
}

pub struct Log {
    tenant: CString,
    /// Away while a call uses it. A panic loses it, and then every call fails.
    client: Option<Client>,
    owned: BTreeMap<Vec<u8>, Owned>,
    /// What the last call returned.
    bytes: Vec<u8>,
    operation: String,
    replies: Vec<Vec<u8>>,
    streams: Vec<Vec<u8>>,
    stream_views: Vec<Bytes>,
    events: Vec<Event>,
    effects: Vec<Effect>,
    event_views: Vec<CEvent>,
    effect_views: Vec<CEffect>,
}

impl Bytes {
    pub fn of(bytes: &[u8]) -> Self {
        Self {
            data: bytes.as_ptr(),
            size: bytes.len(),
        }
    }
    unsafe fn get<'a>(self) -> &'a [u8] {
        list(self.data, self.size)
    }
    unsafe fn text<'a>(self) -> Result<&'a str, i32> {
        std::str::from_utf8(self.get()).map_err(|_| INVALID)
    }
}

unsafe fn list<'a, T>(data: *const T, count: usize) -> &'a [T] {
    match count {
        0 => &[],
        _ => std::slice::from_raw_parts(data, count),
    }
}

/// A part with its values copied out of the caller's memory.
struct Change {
    stream: StreamId,
    epoch: i64,
    expected: i64,
    events: Vec<Event>,
    reply: Vec<u8>,
    outbox: Vec<Vec<u8>>,
}

impl CPart {
    unsafe fn read(&self) -> Result<Change, i32> {
        let event = |event: &CEvent| Event {
            kind: event.kind,
            schema: event.schema,
            payload: event.payload.get().to_vec(),
        };
        let outbox = list(self.outbox, self.outbox_count).iter();
        Ok(Change {
            stream: id(self.stream.get())?,
            epoch: self.epoch,
            expected: self.expected,
            events: list(self.events, self.event_count)
                .iter()
                .map(event)
                .collect(),
            reply: self.reply.get().to_vec(),
            outbox: outbox.map(|item| item.get().to_vec()).collect(),
        })
    }
}

impl Change {
    fn part(&self) -> Part<'_> {
        Part {
            stream: &self.stream,
            epoch: self.epoch,
            expected: self.expected,
            events: &self.events,
            receipt: &self.reply,
            outbox: &self.outbox,
        }
    }
    fn append<'a>(&'a self, operation: &'a str, request: &'a [u8]) -> Append<'a> {
        Append {
            epoch: self.epoch,
            expected: self.expected,
            operation,
            request,
            events: &self.events,
            receipt: &self.reply,
            outbox: &self.outbox,
        }
    }
}

impl CTransaction {
    unsafe fn read(&self) -> Result<TransactionId, i32> {
        Ok(TransactionId {
            operation: self.operation.text()?.into(),
            request: self.request,
        })
    }
}

fn id(stream: &[u8]) -> Result<StreamId, i32> {
    StreamId::decode(stream).ok_or(INVALID)
}

fn code(error: Error) -> i32 {
    match error {
        Error::Refused(refusal) => refused(&refusal),
        Error::Held => HELD,
        Error::Unknown => UNKNOWN,
        // Not accepted, and it can work later.
        Error::Unavailable | Error::Full(_) => UNAVAILABLE,
        Error::Forbidden => FORBIDDEN,
        Error::Outdated(_) => OUTDATED,
    }
}

fn refused(refusal: &Refusal) -> i32 {
    match refusal {
        Refusal::StaleEpoch { .. } | Refusal::UnknownStream => STALE,
        Refusal::OperationConflict => CONFLICT,
        Refusal::SequenceConflict { .. } => MOVED,
        Refusal::Limit => TOO_LARGE,
        Refusal::CorruptHistory { .. } | Refusal::HistoryMismatch => CORRUPT,
        Refusal::Reserved => RESERVED,
        Refusal::NotPrepared => NOT_PREPARED,
        Refusal::Part { error, .. } => refused(error),
        _ => FAILED,
    }
}

impl Log {
    fn with<T>(
        &mut self,
        stream: &[u8],
        brief: bool,
        work: impl FnOnce(&mut Stream) -> Result<T, Error>,
    ) -> Result<T, i32> {
        let id = id(stream)?;
        let mut client = self.client.take().ok_or(FAILED)?;
        let patience = client.patience;
        if brief {
            client.patience = patience.min(BRIEF);
        }
        let mut stream = Stream::new(client, id);
        let result = work(&mut stream);
        stream.client.patience = patience;
        self.client = Some(stream.client);
        result.map_err(code)
    }

    /// For commands that are not about one stream.
    fn direct<T>(&mut self, work: impl FnOnce(&mut Client) -> T) -> Result<T, i32> {
        // As in `with`: after a panic, the client is not used again.
        let mut client = self.client.take().ok_or(FAILED)?;
        let result = work(&mut client);
        self.client = Some(client);
        Ok(result)
    }

    fn receipt(&mut self, receipt: Receipt, replayed: bool) -> CReceipt {
        self.bytes = receipt.reply;
        CReceipt {
            head: receipt.head,
            reply: Bytes::of(&self.bytes),
            replayed: replayed.into(),
        }
    }

    unsafe fn receipts(&mut self, found: Vec<Receipt>, replayed: bool, out: *mut CReceipt) {
        let heads: Vec<_> = found.iter().map(|one| one.head).collect();
        self.replies = found.into_iter().map(|one| one.reply).collect();
        for (at, (head, reply)) in heads.into_iter().zip(&self.replies).enumerate() {
            *out.add(at) = CReceipt {
                head,
                reply: Bytes::of(reply),
                replayed: replayed.into(),
            };
        }
    }

    unsafe fn decided(
        &mut self,
        found: Option<(Decision, Receipt)>,
        decision: *mut i32,
        receipt: *mut CReceipt,
    ) {
        *decision = match found {
            None => UNDECIDED,
            Some((Decision::Committed, _)) => COMMITTED,
            Some((Decision::Cancelled, _)) => CANCELLED,
        };
        if let Some((_, found)) = found {
            *receipt = self.receipt(found, true);
        }
    }

    fn renew(&mut self) -> Result<(), i32> {
        let now = Instant::now();
        let due = self.owned.iter().filter(|(_, owned)| owned.due <= now);
        let due: Vec<_> = due.map(|(id, owned)| (id.clone(), owned.epoch)).collect();
        for (id, epoch) in due {
            match self.with(&id, true, |stream| stream.renew(epoch)) {
                Ok(lease) => {
                    if let Some(owned) = self.owned.get_mut(&id) {
                        owned.due = now + lease / 3;
                    }
                }
                // Its next command hears this too.
                Err(STALE) => drop(self.owned.remove(&id)),
                // The others would wait for the same nodes.
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }
}

/// A panic is a bug here. The command it interrupted can be stored.
unsafe fn call(log: *mut Log, work: impl FnOnce(&mut Log) -> Result<(), i32>) -> i32 {
    let Some(log) = log.as_mut() else {
        return INVALID;
    };
    match catch_unwind(AssertUnwindSafe(|| work(log))) {
        Ok(Ok(())) => OK,
        Ok(Err(code)) => code,
        Err(_) => UNKNOWN,
    }
}

#[no_mangle]
pub unsafe extern "C" fn atto_eventlog_open(
    directory: *const c_char,
    error: *mut c_char,
    size: usize,
) -> *mut Log {
    let open = || {
        if directory.is_null() {
            return Err("needs a directory".to_string());
        }
        let directory = OsStr::from_bytes(CStr::from_ptr(directory).to_bytes());
        let (tenant, client) = config::read(Path::new(directory))?;
        Ok(Log {
            tenant: CString::new(tenant).map_err(|e| e.to_string())?,
            client: Some(client),
            owned: BTreeMap::new(),
            bytes: vec![],
            operation: String::new(),
            replies: vec![],
            streams: vec![],
            stream_views: vec![],
            events: vec![],
            effects: vec![],
            event_views: vec![],
            effect_views: vec![],
        })
    };
    let result = catch_unwind(AssertUnwindSafe(open));
    let why = match result.unwrap_or_else(|_| Err("failed".into())) {
        Ok(log) => return Box::into_raw(Box::new(log)),
        Err(why) => why,
    };
    if !error.is_null() && size > 0 {
        let length = why.len().min(size - 1);
        std::ptr::copy_nonoverlapping(why.as_ptr(), error.cast(), length);
        *error.add(length) = 0;
    }
    std::ptr::null_mut()
}

#[no_mangle]
pub unsafe extern "C" fn atto_eventlog_close(log: *mut Log) {
    if !log.is_null() {
        drop(Box::from_raw(log));
    }
}

#[no_mangle]
pub unsafe extern "C" fn atto_eventlog_tenant(log: *const Log) -> *const c_char {
    (*log).tenant.as_ptr()
}

#[no_mangle]
pub unsafe extern "C" fn atto_eventlog_take(
    log: *mut Log,
    stream: Bytes,
    epoch: *mut i64,
    head: *mut i64,
) -> i32 {
    call(log, |log| {
        let id = stream.get();
        let (new, at) = log.with(id, false, |stream| stream.try_take())?;
        let owned = Owned {
            epoch: new,
            due: Instant::now(),
        };
        log.owned.insert(id.to_vec(), owned);
        (*epoch, *head) = (new, at);
        Ok(())
    })
}

#[no_mangle]
pub unsafe extern "C" fn atto_eventlog_snapshot(
    log: *mut Log,
    stream: Bytes,
    sequence: *mut i64,
    schema: *mut u32,
    state: *mut Bytes,
) -> i32 {
    call(log, |log| {
        let found = log.with(stream.get(), false, |stream| stream.snapshot())?;
        let (at, form, bytes) = found.map_or((0, 0, vec![]), |s| (s.sequence, s.schema, s.state));
        log.bytes = bytes;
        (*sequence, *schema, *state) = (at, form, Bytes::of(&log.bytes));
        Ok(())
    })
}

#[no_mangle]
pub unsafe extern "C" fn atto_eventlog_read(
    log: *mut Log,
    stream: Bytes,
    after: i64,
    events: *mut *const CEvent,
    count: *mut usize,
) -> i32 {
    call(log, |log| {
        let page = log.with(stream.get(), false, |stream| stream.read(after, EVENTS))?;
        log.events = page.into_iter().map(|one| one.event).collect();
        let view = |event: &Event| CEvent {
            kind: event.kind,
            schema: event.schema,
            payload: Bytes::of(&event.payload),
        };
        log.event_views = log.events.iter().map(view).collect();
        (*events, *count) = (log.event_views.as_ptr(), log.event_views.len());
        Ok(())
    })
}

#[no_mangle]
pub unsafe extern "C" fn atto_eventlog_append(
    log: *mut Log,
    stream: Bytes,
    epoch: i64,
    expected: i64,
    operation: Bytes,
    request: Bytes,
    events: *const CEvent,
    event_count: usize,
    reply: Bytes,
    outbox: *const Bytes,
    outbox_count: usize,
    receipt: *mut CReceipt,
) -> i32 {
    call(log, |log| {
        let part = CPart {
            stream,
            epoch,
            expected,
            events,
            event_count,
            reply,
            outbox,
            outbox_count,
        };
        let change = part.read()?;
        let append = change.append(operation.text()?, request.get());
        let appended = log.with(stream.get(), false, |stream| stream.append(&append))?;
        let (found, replayed) = match appended {
            Appended::Committed(receipt) => (receipt, false),
            Appended::Replayed(receipt) => (receipt, true),
        };
        *receipt = log.receipt(found, replayed);
        Ok(())
    })
}

#[no_mangle]
pub unsafe extern "C" fn atto_eventlog_resolve(
    log: *mut Log,
    stream: Bytes,
    epoch: i64,
    operation: Bytes,
    request: Bytes,
    found: *mut i32,
    receipt: *mut CReceipt,
) -> i32 {
    call(log, |log| {
        let (operation, request) = (operation.text()?, request.get());
        let answer = log.with(stream.get(), false, |stream| {
            stream.resolve(epoch, operation, request)
        })?;
        *found = answer.is_some().into();
        if let Some(answer) = answer {
            *receipt = log.receipt(answer, true);
        }
        Ok(())
    })
}

#[no_mangle]
pub unsafe extern "C" fn atto_eventlog_save(
    log: *mut Log,
    stream: Bytes,
    epoch: i64,
    sequence: i64,
    schema: u32,
    state: Bytes,
) -> i32 {
    call(log, |log| {
        let snapshot = Snapshot {
            sequence,
            epoch,
            schema,
            state: state.get().to_vec(),
        };
        log.with(stream.get(), true, |stream| stream.save_snapshot(&snapshot))
    })
}

#[no_mangle]
pub unsafe extern "C" fn atto_eventlog_pending(
    log: *mut Log,
    stream: Bytes,
    epoch: i64,
    skip: u32,
    effects: *mut *const CEffect,
    count: *mut usize,
) -> i32 {
    call(log, |log| {
        log.effects = log.with(stream.get(), false, |stream| {
            stream.pending_after(epoch, skip, EFFECTS)
        })?;
        let view = |effect: &Effect| CEffect {
            operation: Bytes::of(effect.operation.as_bytes()),
            position: effect.position,
            payload: Bytes::of(&effect.payload),
        };
        log.effect_views = log.effects.iter().map(view).collect();
        (*effects, *count) = (log.effect_views.as_ptr(), log.effect_views.len());
        Ok(())
    })
}

#[no_mangle]
pub unsafe extern "C" fn atto_eventlog_confirm(
    log: *mut Log,
    stream: Bytes,
    epoch: i64,
    operation: Bytes,
    position: i64,
) -> i32 {
    call(log, |log| {
        let effect = Effect {
            operation: operation.text()?.into(),
            position,
            payload: vec![],
        };
        let found = log.with(stream.get(), false, |stream| {
            stream.delivered(epoch, &effect)
        })?;
        found.then_some(()).ok_or(NOT_FOUND)
    })
}

#[no_mangle]
pub unsafe extern "C" fn atto_eventlog_renew(log: *mut Log) -> i32 {
    call(log, Log::renew)
}

#[no_mangle]
pub unsafe extern "C" fn atto_eventlog_release(log: *mut Log, stream: Bytes, epoch: i64) -> i32 {
    call(log, |log| {
        let id = stream.get();
        // If the nodes do not hear it, they wait for one lease.
        if log.owned.get(id).is_some_and(|owned| owned.epoch == epoch) {
            log.owned.remove(id);
        }
        log.with(id, true, |stream| stream.release(epoch))
    })
}

#[no_mangle]
pub unsafe extern "C" fn atto_eventlog_append_all(
    log: *mut Log,
    operation: Bytes,
    request: Bytes,
    parts: *const CPart,
    count: usize,
    receipts: *mut CReceipt,
    refused: *mut usize,
) -> i32 {
    call(log, |log| {
        *refused = count;
        let (operation, request) = (operation.text()?, request.get());
        let changes = list(parts, count).iter().map(|part| part.read());
        let changes = changes.collect::<Result<Vec<_>, _>>()?;
        let parts: Vec<_> = changes.iter().map(Change::part).collect();
        let result = log.direct(|client| client.append_all(operation, request, &parts))?;
        if let Err(Error::Refused(Refusal::Part { part, .. })) = &result {
            *refused = *part;
        }
        let (found, replayed) = match result.map_err(code)? {
            AllAppended::Committed(receipts) => (receipts, false),
            AllAppended::Replayed(receipts) => (receipts, true),
        };
        log.receipts(found, replayed, receipts);
        Ok(())
    })
}

#[no_mangle]
pub unsafe extern "C" fn atto_eventlog_resolve_all(
    log: *mut Log,
    operation: Bytes,
    request: Bytes,
    parts: *const CPart,
    count: usize,
    found: *mut i32,
    receipts: *mut CReceipt,
) -> i32 {
    call(log, |log| {
        let (operation, request) = (operation.text()?, request.get());
        let owners = list(parts, count).iter();
        let owners = owners.map(|part| Ok((id(part.stream.get())?, part.epoch)));
        let owners = owners.collect::<Result<Vec<_>, i32>>()?;
        let owners: Vec<_> = owners.iter().map(|(id, epoch)| (id, *epoch)).collect();
        let answer = log
            .direct(|client| client.resolve_all(operation, request, &owners))?
            .map_err(code)?;
        *found = answer.is_some().into();
        if let Some(answer) = answer {
            log.receipts(answer, true, receipts);
        }
        Ok(())
    })
}

#[no_mangle]
pub unsafe extern "C" fn atto_eventlog_digest(request: Bytes, digest: *mut u8) {
    let id = TransactionId::new("", request.get());
    std::ptr::copy_nonoverlapping(id.request.as_ptr(), digest, id.request.len());
}

#[no_mangle]
pub unsafe extern "C" fn atto_eventlog_prepare(
    log: *mut Log,
    operation: Bytes,
    request: Bytes,
    part: *const CPart,
    home: Bytes,
    decision: *mut i32,
    receipt: *mut CReceipt,
) -> i32 {
    call(log, |log| {
        let change = (*part).read()?;
        let append = change.append(operation.text()?, request.get());
        let prepared = log.with((*part).stream.get(), false, |stream| {
            stream.prepare(&append, home.get())
        })?;
        let found = match prepared {
            Preparation::Waiting => None,
            Preparation::Decided(decision, receipt) => Some((decision, receipt)),
        };
        log.decided(found, decision, receipt);
        Ok(())
    })
}

#[no_mangle]
pub unsafe extern "C" fn atto_eventlog_commit_prepared(
    log: *mut Log,
    stream: Bytes,
    epoch: i64,
    transaction: *const CTransaction,
    receipt: *mut CReceipt,
) -> i32 {
    call(log, |log| {
        let id = (*transaction).read()?;
        let found = log.with(stream.get(), false, |stream| {
            stream.commit_prepared(epoch, &id)
        })?;
        *receipt = log.receipt(found, false);
        Ok(())
    })
}

#[no_mangle]
pub unsafe extern "C" fn atto_eventlog_cancel(
    log: *mut Log,
    stream: Bytes,
    epoch: i64,
    transaction: *const CTransaction,
    reply: Bytes,
    receipt: *mut CReceipt,
) -> i32 {
    call(log, |log| {
        let id = (*transaction).read()?;
        let found = log.with(stream.get(), false, |stream| {
            stream.cancel(epoch, &id, reply.get())
        })?;
        *receipt = log.receipt(found, false);
        Ok(())
    })
}

#[no_mangle]
pub unsafe extern "C" fn atto_eventlog_in_doubt(
    log: *mut Log,
    stream: Bytes,
    found: *mut i32,
    transaction: *mut CTransaction,
    home: *mut Bytes,
) -> i32 {
    call(log, |log| {
        let waits = log.with(stream.get(), false, |stream| stream.in_doubt())?;
        *found = waits.is_some().into();
        if let Some(waits) = waits {
            log.bytes = waits.home;
            log.operation = waits.id.operation;
            *home = Bytes::of(&log.bytes);
            *transaction = CTransaction {
                operation: Bytes::of(log.operation.as_bytes()),
                request: waits.id.request,
            };
        }
        Ok(())
    })
}

#[no_mangle]
pub unsafe extern "C" fn atto_eventlog_waiting(
    log: *mut Log,
    after: Bytes,
    limit: u32,
    streams: *mut *const Bytes,
    count: *mut usize,
) -> i32 {
    call(log, |log| {
        let after = match after.get() {
            [] => None,
            stream => Some(id(stream)?),
        };
        let tenant = log.tenant.to_string_lossy().into_owned();
        // The caller has other work to do, and can ask again later.
        let found = log.direct(|client| {
            let patience = client.patience;
            client.patience = patience.min(BRIEF);
            let found = client.waiting(&tenant, after.as_ref(), limit);
            client.patience = patience;
            found
        })?;
        log.streams = found.map_err(code)?.iter().map(StreamId::encode).collect();
        log.stream_views = log.streams.iter().map(|one| Bytes::of(one)).collect();
        *streams = log.stream_views.as_ptr();
        *count = log.stream_views.len();
        Ok(())
    })
}

#[no_mangle]
pub unsafe extern "C" fn atto_eventlog_decision(
    log: *mut Log,
    home: Bytes,
    transaction: *const CTransaction,
    decision: *mut i32,
    receipt: *mut CReceipt,
) -> i32 {
    call(log, |log| {
        let id = (*transaction).read()?;
        let found = log.with(home.get(), false, |stream| stream.decision(&id))?;
        log.decided(found, decision, receipt);
        Ok(())
    })
}
