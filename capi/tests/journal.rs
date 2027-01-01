//! Every function of `atto_eventlog.h` on five nodes.
mod support;

use atto_eventlog_c::*;
use std::env::consts::{DLL_PREFIX, DLL_SUFFIX};
use std::ffi::{CStr, CString};
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::process::Command;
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

/// What C code would do with one transaction.
struct Transaction {
    operation: &'static str,
    request: &'static [u8],
}

const NOTHING: Bytes = EMPTY.reply;

impl Transaction {
    fn id(&self) -> CTransaction {
        let mut request = [0; 32];
        unsafe { atto_eventlog_digest(Bytes::of(self.request), request.as_mut_ptr()) };
        CTransaction {
            operation: Bytes::of(self.operation.as_bytes()),
            request,
        }
    }
    /// One event for each owner.
    fn append_all(&self, owners: &mut [Owner], payload: &[u8]) -> Result<bool, (i32, usize)> {
        let event = CEvent {
            kind: 7,
            schema: 3,
            payload: Bytes::of(payload),
        };
        let outbox = [Bytes::of(b"send")];
        let parts: Vec<_> = owners.iter().map(|o| o.part(&event, &outbox)).collect();
        let (mut receipts, mut refused) = (vec![EMPTY; parts.len()], 77);
        let (operation, request) = (self.id().operation, Bytes::of(self.request));
        let code = unsafe {
            atto_eventlog_append_all(
                owners[0].log,
                operation,
                request,
                parts.as_ptr(),
                parts.len(),
                receipts.as_mut_ptr(),
                &mut refused,
            )
        };
        result(code).map_err(|code| (code, refused))?;
        assert_eq!(refused, parts.len());
        for (owner, receipt) in owners.iter_mut().zip(&receipts) {
            owner.head = receipt.head;
            assert_eq!(copy(receipt.reply), owner.id);
        }
        Ok(receipts[0].replayed == 1)
    }
    fn resolve_all(&self, owners: &[Owner]) -> Result<Option<Vec<i64>>, i32> {
        let parts: Vec<_> = owners.iter().map(|o| o.part(null(), &[])).collect();
        let (mut receipts, mut found) = (vec![EMPTY; parts.len()], 7);
        result(unsafe {
            atto_eventlog_resolve_all(
                owners[0].log,
                self.id().operation,
                Bytes::of(self.request),
                parts.as_ptr(),
                parts.len(),
                &mut found,
                receipts.as_mut_ptr(),
            )
        })?;
        let same = |(o, r): (&Owner, &CReceipt)| copy(r.reply) == o.id && r.replayed == 1;
        assert!(found == 0 || owners.iter().zip(&receipts).all(same));
        Ok((found == 1).then(|| receipts.iter().map(|one| one.head).collect()))
    }
    fn prepare(&self, owner: &Owner, payload: &[u8], home: &[u8]) -> Result<Decided, i32> {
        let event = CEvent {
            kind: 7,
            schema: 3,
            payload: Bytes::of(payload),
        };
        let (mut decision, mut receipt) = (7, EMPTY);
        let outbox = [Bytes::of(b"send")];
        result(unsafe {
            atto_eventlog_prepare(
                owner.log,
                self.id().operation,
                Bytes::of(self.request),
                &owner.part(&event, &outbox),
                Bytes::of(home),
                &mut decision,
                &mut receipt,
            )
        })?;
        Ok((decision, receipt.head, copy(receipt.reply)))
    }
    fn commit(&self, owner: &mut Owner) -> Result<Vec<u8>, i32> {
        let (stream, mut receipt) = (Bytes::of(&owner.id), EMPTY);
        result(unsafe {
            atto_eventlog_commit_prepared(owner.log, stream, owner.epoch, &self.id(), &mut receipt)
        })?;
        owner.head = receipt.head;
        Ok(copy(receipt.reply))
    }
    fn cancel(&self, owner: &Owner) -> Result<(i64, Vec<u8>), i32> {
        let (stream, mut receipt) = (Bytes::of(&owner.id), EMPTY);
        let (id, reply) = (self.id(), Bytes::of(b"no"));
        result(unsafe {
            atto_eventlog_cancel(owner.log, stream, owner.epoch, &id, reply, &mut receipt)
        })?;
        Ok((receipt.head, copy(receipt.reply)))
    }
    /// Asks with another handle than the home's owner has.
    fn decision(&self, log: *mut Log, home: &[u8]) -> Result<Decided, i32> {
        let (mut decision, mut receipt) = (7, EMPTY);
        let id = self.id();
        result(unsafe {
            atto_eventlog_decision(log, Bytes::of(home), &id, &mut decision, &mut receipt)
        })?;
        Ok((decision, receipt.head, copy(receipt.reply)))
    }
}

/// A decision with the head and the reply in its receipt.
type Decided = (i32, i64, Vec<u8>);
/// An operation, the digest of its request, and the home.
type Waits = (Vec<u8>, [u8; 32], Vec<u8>);

impl Owner {
    /// The reply is the stream's name.
    fn part(&self, event: *const CEvent, outbox: &[Bytes]) -> CPart {
        CPart {
            stream: Bytes::of(&self.id),
            epoch: self.epoch,
            expected: self.head,
            events: event,
            event_count: (!event.is_null()).into(),
            reply: Bytes::of(&self.id),
            outbox: outbox.as_ptr(),
            outbox_count: outbox.len(),
        }
    }
    fn in_doubt(&self) -> Result<Option<Waits>, i32> {
        let nothing = CTransaction {
            operation: NOTHING,
            request: [0; 32],
        };
        let (mut found, mut id, mut home) = (7, nothing, NOTHING);
        let stream = Bytes::of(&self.id);
        result(unsafe {
            atto_eventlog_in_doubt(self.log, stream, &mut found, &mut id, &mut home)
        })?;
        Ok((found == 1).then(|| (copy(id.operation), id.request, copy(home))))
    }
}

#[test]
fn a_program_in_c_can_change_several_streams_together() {
    let groups = [Cluster::new(&[TENANT], 1000), Cluster::new(&[TENANT], 1000)];
    let open = |n: usize, name| open(&directory(&groups[n], TENANT, name)).unwrap();
    let (here, there) = (open(0, "here"), open(1, "there"));
    let mut owners = [Owner::new(here, 1), Owner::new(here, 2)];
    for owner in &mut owners {
        eventually("a leader", || owner.take().ok());
    }
    let of = |operation| Transaction {
        operation,
        request: b"move 5",
    };

    // In one group.
    let t = of("t");
    assert_eq!(t.resolve_all(&owners), Ok(None));
    assert_eq!(t.append_all(&mut owners, b"x"), Ok(false));
    assert_eq!(t.append_all(&mut owners, b"x"), Ok(true));
    assert_eq!(t.resolve_all(&owners), Ok(Some(vec![1, 1])));
    for owner in &owners {
        assert_eq!(owner.read(0), Ok(vec![(7, 3, b"x".to_vec())]));
        assert_eq!(
            owner.pending(0),
            Ok(vec![("t".into(), 0, b"send".to_vec())])
        );
    }
    let other = Transaction {
        operation: "t",
        request: b"move 6",
    };
    assert_eq!(other.append_all(&mut owners, b"x").unwrap_err().0, CONFLICT);
    assert_eq!(other.resolve_all(&owners), Err(CONFLICT));
    owners[1].head = 0;
    assert_eq!(of("u").append_all(&mut owners, b"x"), Err((MOVED, 1)));
    owners[1].head = 1;
    owners[0].epoch -= 1;
    assert_eq!(of("u").append_all(&mut owners, b"x"), Err((STALE, 0)));
    owners[0].epoch += 1;
    assert_eq!(owners[1].read(1), Ok(vec![]));
    let big = of("big").append_all(&mut owners, &[0; 2100]);
    assert_eq!(big, Err((TOO_LARGE, 2)));

    // Between two groups, and the payer is the home.
    let [home, _] = &mut owners;
    let mut far = Owner::new(there, 9);
    eventually("the other leader", || far.take().ok());
    let t = of("far");
    let waiting = (UNDECIDED, 0, vec![]);
    assert_eq!(far.in_doubt(), Ok(None));
    assert_eq!(t.commit(&mut far), Err(NOT_PREPARED));
    assert_eq!(t.prepare(&far, b"y", b"bank 0"), Ok(waiting.clone()));
    assert_eq!(t.prepare(&far, b"y", b"bank 0"), Ok(waiting.clone()));
    assert_eq!(far.append("other", &[b"z"], &[]), Err(RESERVED));
    assert_eq!(far.read(0), Ok(vec![]));
    assert_eq!(far.pending(0), Ok(vec![]));
    let found = far.in_doubt().unwrap().unwrap();
    assert_eq!(found, (b"far".to_vec(), t.id().request, b"bank 0".to_vec()));
    let asker = open(0, "asker");
    let at = home.id.clone();
    // It can reach a node that is a little behind.
    let decided = |t: &Transaction| {
        let ask = || t.decision(asker, &at).ok();
        eventually("the decision", || {
            ask().filter(|found| found.0 != UNDECIDED)
        })
    };
    assert_eq!(t.decision(asker, &home.id), Ok(waiting.clone()));
    // `Owner::append` has the request that commits it in the home.
    let t = Transaction {
        operation: "pays",
        request: b"request",
    };
    assert_eq!(of("far").cancel(home), Ok((1, b"no".to_vec())));
    assert_eq!(decided(&of("far")), (CANCELLED, 1, b"no".to_vec()));
    assert_eq!(of("far").cancel(&far), Ok((0, b"no".to_vec())));
    assert_eq!(
        of("far").prepare(&far, b"y", b"bank 0"),
        Ok((CANCELLED, 0, b"no".to_vec()))
    );
    assert_eq!(far.in_doubt(), Ok(None));

    assert_eq!(t.prepare(&far, b"y", b"bank 0"), Ok(waiting));
    home.append("pays", &[b"-5"], &[]).unwrap();
    assert_eq!(t.cancel(home), Err(CONFLICT));
    assert_eq!(decided(&t), (COMMITTED, 2, b"reply".to_vec()));
    for _ in 0..2 {
        let id = far.id.clone();
        assert_eq!(t.commit(&mut far), Ok(id));
    }
    assert_eq!(far.head, 1);
    assert_eq!(t.cancel(&far), Err(CONFLICT));
    assert_eq!(
        t.prepare(&far, b"y", b"bank 0"),
        Ok((COMMITTED, 1, far.id.clone()))
    );
    assert_eq!(far.read(0), Ok(vec![(7, 3, b"y".to_vec())]));
    assert_eq!(
        far.pending(0),
        Ok(vec![("pays".into(), 0, b"send".to_vec())])
    );

    far.epoch -= 1;
    assert_eq!(of("late").prepare(&far, b"y", b"bank 0"), Err(STALE));
    for log in [here, there, asker] {
        unsafe { atto_eventlog_close(log) };
    }
}

/// The header and the library fit together, and this is how to use them.
#[test]
fn a_transfer_written_in_c() {
    let groups = [Cluster::new(&[TENANT], 1000), Cluster::new(&[TENANT], 1000)];
    for group in &groups {
        let mut first = Owner::new(open(&directory(group, TENANT, "first")).unwrap(), 1);
        eventually("a leader", || first.take().ok());
        first.release().unwrap();
        unsafe { atto_eventlog_close(first.log) };
    }
    // It is there already. Only Cargo knows where.
    let cargo = Command::new(env!("CARGO"))
        .args(["build", "--locked", "--lib", "--message-format=json"])
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .output()
        .unwrap();
    let told = String::from_utf8(cargo.stdout).unwrap();
    let name = format!("{DLL_PREFIX}atto_eventlog_c{DLL_SUFFIX}");
    let library = told
        .split('"')
        .map(Path::new)
        .find(|path| path.ends_with(&name));
    let libraries = library.unwrap().parent().unwrap().display().to_string();
    let dir = tempfile::tempdir().unwrap();
    let program = dir.path().join("transfer");
    let built = Command::new("cc")
        .args(["-std=c99", "-Wall", "-Wextra", "-Werror", "-pedantic"])
        .arg(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/transfer.c"))
        .args([format!("-L{libraries}"), format!("-Wl,-rpath,{libraries}")])
        .args(["-latto_eventlog_c", "-o"])
        .arg(&program)
        .status();
    assert!(built.unwrap().success());
    let hex = |key| -> String {
        let id = stream(TENANT, key).encode();
        id.iter().map(|byte| format!("{byte:02x}")).collect()
    };
    let done = Command::new(program)
        .args(groups.each_ref().map(|group| directory(group, TENANT, "c")))
        .args([hex(1), hex(9), hex(2)])
        .output()
        .unwrap();
    assert_eq!(String::from_utf8_lossy(&done.stderr), "");
    assert_eq!(done.stdout, b"moved\n");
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
