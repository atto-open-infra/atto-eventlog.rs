//! Every function of `atto_eventlog.h` on five nodes.
mod support;

use atto_eventlog_c::*;
use std::ffi::{CStr, CString};
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::ptr::null;
use support::nodes::{eventually, stream, Cluster};
use support::{directory, TENANT};

/// Not a test by itself: the others run this binary again as a node.
#[test]
fn node_process() {
    support::nodes::node_process();
}

fn open(dir: &Path) -> Result<*mut Log, String> {
    let dir = CString::new(dir.as_os_str().as_bytes()).unwrap();
    let mut why = [1; 40];
    let log = unsafe { atto_eventlog_open(dir.as_ptr(), why.as_mut_ptr(), why.len()) };
    if log.is_null() {
        let why = unsafe { CStr::from_ptr(why.as_ptr()) };
        return Err(why.to_str().unwrap().into());
    }
    Ok(log)
}

/// What C code would do, with the results copied out.
struct Owner {
    log: *mut Log,
    id: Vec<u8>,
    epoch: i64,
    head: i64,
}

type Stored = Result<(i64, Vec<u8>, bool), i32>;

const EMPTY: CReceipt = CReceipt {
    head: 0,
    reply: Bytes {
        data: null(),
        size: 0,
    },
    replayed: 0,
};

fn copy(bytes: Bytes) -> Vec<u8> {
    match bytes.size {
        0 => vec![],
        size => unsafe { std::slice::from_raw_parts(bytes.data, size) }.to_vec(),
    }
}

fn result(code: i32) -> Result<(), i32> {
    (code == OK).then_some(()).ok_or(code)
}

impl Owner {
    fn new(log: *mut Log, key: i64) -> Self {
        let id = stream(TENANT, key).encode();
        let (epoch, head) = (0, 0);
        Self {
            log,
            id,
            epoch,
            head,
        }
    }
    fn take(&mut self) -> Result<(), i32> {
        let id = Bytes::of(&self.id);
        result(unsafe { atto_eventlog_take(self.log, id, &mut self.epoch, &mut self.head) })
    }
    fn append(&mut self, operation: &str, events: &[&[u8]], outbox: &[&[u8]]) -> Stored {
        let event = |payload: &&[u8]| CEvent {
            kind: 7,
            schema: 3,
            payload: Bytes::of(payload),
        };
        let events: Vec<_> = events.iter().map(event).collect();
        let outbox: Vec<_> = outbox.iter().map(|item| Bytes::of(item)).collect();
        let mut receipt = EMPTY;
        result(unsafe {
            atto_eventlog_append(
                self.log,
                Bytes::of(&self.id),
                self.epoch,
                self.head,
                Bytes::of(operation.as_bytes()),
                Bytes::of(b"request"),
                events.as_ptr(),
                events.len(),
                Bytes::of(b"reply"),
                outbox.as_ptr(),
                outbox.len(),
                &mut receipt,
            )
        })?;
        self.head = receipt.head;
        Ok((receipt.head, copy(receipt.reply), receipt.replayed == 1))
    }
    fn resolve(&self, operation: &[u8], request: &[u8]) -> Result<Option<(i64, Vec<u8>)>, i32> {
        let (mut found, mut receipt) = (7, EMPTY);
        result(unsafe {
            atto_eventlog_resolve(
                self.log,
                Bytes::of(&self.id),
                self.epoch,
                Bytes::of(operation),
                Bytes::of(request),
                &mut found,
                &mut receipt,
            )
        })?;
        Ok((found == 1).then(|| (receipt.head, copy(receipt.reply))))
    }
    fn read(&self, after: i64) -> Result<Vec<(u32, u32, Vec<u8>)>, i32> {
        let (mut events, mut count) = (null(), 9);
        let id = Bytes::of(&self.id);
        result(unsafe { atto_eventlog_read(self.log, id, after, &mut events, &mut count) })?;
        let all = (0..count).map(|at| unsafe { *events.add(at) });
        Ok(all.map(|e| (e.kind, e.schema, copy(e.payload))).collect())
    }
    fn save(&self, sequence: i64, state: &[u8]) -> Result<(), i32> {
        let (id, state) = (Bytes::of(&self.id), Bytes::of(state));
        result(unsafe { atto_eventlog_save(self.log, id, self.epoch, sequence, 5, state) })
    }
    fn snapshot(&self) -> Result<(i64, u32, Vec<u8>), i32> {
        let (mut sequence, mut schema, mut state) = (9, 9, EMPTY.reply);
        let id = Bytes::of(&self.id);
        result(unsafe {
            atto_eventlog_snapshot(self.log, id, &mut sequence, &mut schema, &mut state)
        })?;
        Ok((sequence, schema, copy(state)))
    }
    fn pending(&self, skip: u32) -> Result<Vec<(String, i64, Vec<u8>)>, i32> {
        let (mut effects, mut count) = (null(), 9);
        let id = Bytes::of(&self.id);
        result(unsafe {
            atto_eventlog_pending(self.log, id, self.epoch, skip, &mut effects, &mut count)
        })?;
        let all = (0..count).map(|at| unsafe { *effects.add(at) });
        let text = |bytes| String::from_utf8(copy(bytes)).unwrap();
        Ok(all
            .map(|e| (text(e.operation), e.position, copy(e.payload)))
            .collect())
    }
    fn confirm(&self, operation: &str, position: i64) -> Result<(), i32> {
        let (id, operation) = (Bytes::of(&self.id), Bytes::of(operation.as_bytes()));
        result(unsafe { atto_eventlog_confirm(self.log, id, self.epoch, operation, position) })
    }
    fn renew(&self) -> Result<(), i32> {
        result(unsafe { atto_eventlog_renew(self.log) })
    }
    fn release(&self) -> Result<(), i32> {
        result(unsafe { atto_eventlog_release(self.log, Bytes::of(&self.id), self.epoch) })
    }
}

#[test]
fn a_program_in_c_can_own_a_stream() {
    let cluster = Cluster::with_lease(&[TENANT, "other"], 1000, 1500);
    let (one, two) = (
        open(&directory(&cluster, TENANT, "one")).unwrap(),
        open(&directory(&cluster, TENANT, "two")).unwrap(),
    );
    assert_eq!(
        unsafe { CStr::from_ptr(atto_eventlog_tenant(one)) },
        c"acme"
    );
    let mut a = Owner::new(one, 1);
    a.take().unwrap();
    assert!(a.epoch > 0 && a.head == 0);
    assert_eq!(a.read(0), Ok(vec![]));
    assert_eq!(a.snapshot(), Ok((0, 0, vec![])));
    assert_eq!(a.pending(0), Ok(vec![]));

    // Empty values are values too.
    let reply = || b"reply".to_vec();
    assert_eq!(
        a.append("a", &[b"x", b""], &[b"", b"y"]),
        Ok((2, reply(), false))
    );
    assert_eq!(
        a.append("a", &[b"x", b""], &[b"", b"y"]),
        Ok((2, reply(), true))
    );
    assert_eq!(a.append("refused", &[], &[]), Ok((2, reply(), false)));
    let events = vec![(7, 3, b"x".to_vec()), (7, 3, vec![])];
    assert_eq!(a.read(0), Ok(events.clone()));
    assert_eq!(a.read(1), Ok(events[1..].to_vec()));

    assert_eq!(a.resolve(b"a", b"request"), Ok(Some((2, reply()))));
    assert_eq!(a.resolve(b"a", b"another"), Err(CONFLICT));
    assert_eq!(a.resolve(b"new", b"request"), Ok(None));
    assert_eq!(a.resolve(b"\xff", b"request"), Err(INVALID));
    a.head = 1;
    assert_eq!(a.append("moved", &[b"z"], &[]), Err(MOVED));
    a.head = 2;
    assert_eq!(a.append("big", &[&[0; 4096]], &[]), Err(TOO_LARGE));
    assert_eq!(a.append("big", &[&[0; 3000]], &[]), Ok((3, reply(), false)));

    assert_eq!(a.save(2, b"old"), Err(MOVED));
    assert_eq!(a.save(3, &[1; 4096]), Err(TOO_LARGE));
    assert_eq!(a.save(3, b"state"), Ok(()));
    assert_eq!(a.snapshot(), Ok((3, 5, b"state".to_vec())));

    // More effects than fit in one page.
    let many: Vec<_> = (0..150).map(|n: u32| n.to_be_bytes()).collect();
    let many: Vec<&[u8]> = many.iter().map(|n| &n[..]).collect();
    a.append("m1", &[], &many).unwrap();
    a.append("m2", &[], &many).unwrap();
    let first = a.pending(0).unwrap();
    assert_eq!(first[1], ("a".into(), 1, b"y".to_vec()));
    assert_eq!(first.len(), 256);
    let rest = a.pending(256).unwrap();
    assert_eq!(rest.len(), 302 - 256);
    assert_eq!(rest[45], ("m2".into(), 149, many[149].to_vec()));
    assert_eq!(a.pending(302), Ok(vec![]));
    assert_eq!(a.confirm("a", 0), Ok(()));
    assert_eq!(a.confirm("a", 0), Ok(()));
    assert_eq!(a.confirm("a", 2), Err(NOT_FOUND));
    assert_eq!(a.pending(0).unwrap()[0], first[1]);

    // It stays the owner for longer than one lease, because it says so.
    let mut b = Owner::new(two, 1);
    let end = std::time::Instant::now() + std::time::Duration::from_secs(4);
    while std::time::Instant::now() < end {
        assert_eq!(a.renew(), Ok(()));
        assert_eq!(b.take(), Err(HELD));
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    a.release().unwrap();
    b.take().unwrap();
    assert!(b.epoch > a.epoch && b.head == 3);
    assert_eq!(a.append("late", &[b"z"], &[]), Err(STALE));
    assert_eq!(a.append("a", &[b"x", b""], &[]), Err(STALE));
    assert_eq!(a.pending(0), Err(STALE));
    assert_eq!(a.save(3, b"state"), Err(STALE));
    assert_eq!(a.release(), Err(STALE));
    // `a` no longer says that it is there, and `b` ends without a word.
    assert_eq!(a.renew(), Ok(()));
    b.append("b", &[b"b"], &[]).unwrap();
    unsafe { atto_eventlog_close(two) };
    eventually("the end of the lease", || a.take().ok());
    assert_eq!(a.head, 4);

    // Another tenant's stream, and something that is no stream.
    let other = open(&directory(&cluster, "other", "other")).unwrap();
    assert_eq!(Owner::new(other, 1).take(), Err(FORBIDDEN));
    a.id.pop();
    assert_eq!(a.take(), Err(INVALID));
    unsafe {
        assert_eq!(atto_eventlog_renew(std::ptr::null_mut()), INVALID);
        atto_eventlog_close(other);
        atto_eventlog_close(one);
        atto_eventlog_close(std::ptr::null_mut());
    }
}

#[test]
fn nodes_that_do_not_answer_give_an_error_in_time() {
    let mut cluster = Cluster::new(&[TENANT], 1000);
    let dir = directory(&cluster, TENANT, "one");
    let conf = std::fs::read_to_string(dir.join("journal.conf")).unwrap();
    std::fs::write(dir.join("journal.conf"), conf + "patience 1000\n").unwrap();
    let log = open(&dir).unwrap();
    let mut a = Owner::new(log, 1);
    eventually("a leader", || a.take().ok());
    a.append("a", &[b"x"], &[]).unwrap();
    (1..=5).for_each(|id| cluster.kill(id));
    // The node could have saved it before it was gone, for all that a client knows.
    let code = a.append("b", &[b"y"], &[]).unwrap_err();
    assert!([UNKNOWN, UNAVAILABLE].contains(&code), "{code}");
    assert_eq!(a.append("b", &[b"y"], &[]), Err(UNAVAILABLE));
    assert_eq!(a.read(0), Err(UNAVAILABLE));
    assert_eq!(a.take(), Err(UNAVAILABLE));
    (1..=5).for_each(|id| cluster.start(id));
    let stored = eventually("the nodes", || a.append("b", &[b"y"], &[]).ok());
    assert_eq!(stored, (2, b"reply".to_vec(), false));
    unsafe { atto_eventlog_close(log) };
}

#[test]
fn a_wrong_configuration_says_what_is_wrong() {
    let dir = tempfile::tempdir().unwrap();
    let conf = dir.path().join("journal.conf");
    let why = || open(dir.path()).unwrap_err();
    assert_eq!(why().len(), 39, "cut to the buffer");
    for (text, expected) in [
        ("member 1 a:1", "needs a tenant"),
        ("tenant a\n# member 1 a:1", "needs a member"),
        ("tenant a\nmember x a:1", "cannot read: member x a:1"),
        ("tenant a\ntenant b", "cannot read: tenant b"),
    ] {
        std::fs::write(&conf, text).unwrap();
        assert_eq!(why(), expected);
    }
    std::fs::write(&conf, "tenant a\nmember 1 a:1").unwrap();
    assert!(!why().starts_with("cannot read"));
    for name in ["ca.der", "cert.der", "key.der"] {
        std::fs::write(dir.path().join(name), "").unwrap();
    }
    unsafe { atto_eventlog_close(open(dir.path()).unwrap()) };
}
