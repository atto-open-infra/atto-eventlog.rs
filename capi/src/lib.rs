//! The functions of `include/atto_eventlog.h`. That file says what they do.
#![allow(clippy::missing_safety_doc)] // The header has the rules for callers.
mod config;

use atto_eventlog::{
    Append, Appended, Effect, Error as Refusal, Event, Receipt, Snapshot, StreamId,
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

fn code(error: Error) -> i32 {
    match error {
        Error::Refused(refusal) => match refusal {
            Refusal::StaleEpoch { .. } | Refusal::UnknownStream => STALE,
            Refusal::OperationConflict => CONFLICT,
            Refusal::SequenceConflict { .. } => MOVED,
            Refusal::Limit => TOO_LARGE,
            Refusal::CorruptHistory { .. } | Refusal::HistoryMismatch => CORRUPT,
            _ => FAILED,
        },
        Error::Held => HELD,
        Error::Unknown => UNKNOWN,
        // Not accepted, and it can work later.
        Error::Unavailable | Error::Full(_) => UNAVAILABLE,
        Error::Forbidden => FORBIDDEN,
        Error::Outdated(_) => OUTDATED,
    }
}

impl Log {
    fn with<T>(
        &mut self,
        stream: &[u8],
        brief: bool,
        work: impl FnOnce(&mut Stream) -> Result<T, Error>,
    ) -> Result<T, i32> {
        let id = StreamId::decode(stream).ok_or(INVALID)?;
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

    fn receipt(&mut self, receipt: Receipt, replayed: bool) -> CReceipt {
        self.bytes = receipt.reply;
        CReceipt {
            head: receipt.head,
            reply: Bytes::of(&self.bytes),
            replayed: replayed.into(),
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
        let event = |event: &CEvent| Event {
            kind: event.kind,
            schema: event.schema,
            payload: event.payload.get().to_vec(),
        };
        let events: Vec<_> = list(events, event_count).iter().map(event).collect();
        let outbox = list(outbox, outbox_count).iter();
        let outbox: Vec<_> = outbox.map(|item| item.get().to_vec()).collect();
        let append = Append {
            epoch,
            expected,
            operation: operation.text()?,
            request: request.get(),
            events: &events,
            receipt: reply.get(),
            outbox: &outbox,
        };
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
