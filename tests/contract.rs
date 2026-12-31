//! One test per rule in docs/CONTRACT.md, each with its refusal.
mod support;
use atto_eventlog::*;
use std::path::PathBuf;
use support::{append, event, stream};

fn journal() -> (tempfile::TempDir, PathBuf, Journal) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("journal.db");
    let journal = Journal::open(&path).unwrap();
    (dir, path, journal)
}

fn raw(path: &PathBuf, sql: &str) {
    rusqlite::Connection::open(path)
        .unwrap()
        .execute_batch(sql)
        .unwrap();
}

#[test]
fn history_survives_reopening_in_order() {
    let (_dir, path, mut j) = journal();
    let s = stream(1);
    assert_eq!(j.fence(&s, 1).unwrap(), 0);
    let batch = [event(b"a"), event(b"b")];
    let done = j.append(&s, append(1, 0, "op1", &batch)).unwrap();
    assert_eq!(done.receipt().head, 2);
    drop(j);
    let mut j = Journal::open(&path).unwrap();
    let page = j.read(&s, 0, 10).unwrap();
    let seen: Vec<_> = page
        .iter()
        .map(|r| (r.sequence, r.event.payload.as_slice()))
        .collect();
    assert_eq!(seen, [(1, b"a".as_slice()), (2, b"b".as_slice())]);
    assert_eq!(j.read(&s, 1, 1).unwrap(), page[1..]);
    assert!(j.read(&s, 2, 10).unwrap().is_empty());
}

#[test]
fn a_replaced_owner_can_do_nothing() {
    let (_dir, path, mut old) = journal();
    let s = stream(1);
    old.fence(&s, 1).unwrap();
    let one = [event(b"a")];
    old.append(&s, append(1, 0, "op1", &one)).unwrap();
    let mut new = Journal::open(&path).unwrap();
    assert_eq!(new.fence(&s, 2).unwrap(), 1);
    let stale = |r: Error| assert!(matches!(r, Error::StaleEpoch { current: 2 }), "{r:?}");
    let effect = Effect {
        operation: "op1".into(),
        position: 0,
        payload: vec![],
    };
    stale(old.append(&s, append(1, 1, "op2", &one)).unwrap_err());
    // The epoch is checked before the operation ID, even for an exact retry.
    stale(old.append(&s, append(1, 0, "op1", &one)).unwrap_err());
    stale(old.resolve(&s, 1, "op1", b"op1").unwrap_err());
    stale(old.pending(&s, 1, 10).unwrap_err());
    stale(old.delivered(&s, 1, &effect).unwrap_err());
    stale(old.fence(&s, 1).unwrap_err());
    // An epoch the authority has not installed is refused too.
    assert!(new.append(&s, append(3, 1, "op2", &one)).is_err());
    assert_eq!(new.read(&s, 0, 10).unwrap().len(), 1);
}

#[test]
fn an_exact_retry_returns_the_first_receipt_across_owners() {
    let (_dir, _path, mut j) = journal();
    let s = stream(1);
    j.fence(&s, 1).unwrap();
    let one = [event(b"a")];
    let first = j.append(&s, append(1, 0, "op1", &one)).unwrap();
    j.append(&s, append(1, 1, "op2", &one)).unwrap();
    j.fence(&s, 2).unwrap();
    let mut retry = append(2, 0, "op1", &one);
    retry.receipt = b"a different reply";
    let again = j.append(&s, retry).unwrap();
    assert!(matches!(&again, Appended::Replayed(r) if r == first.receipt()));
    assert_eq!(
        j.resolve(&s, 2, "op1", b"op1").unwrap().as_ref(),
        Some(first.receipt())
    );
    assert_eq!(j.read(&s, 0, 10).unwrap().len(), 2);
}

#[test]
fn an_operation_id_cannot_change_meaning() {
    let (_dir, _path, mut j) = journal();
    let s = stream(1);
    j.fence(&s, 1).unwrap();
    let one = [event(b"a")];
    j.append(&s, append(1, 0, "op1", &one)).unwrap();
    let mut other = append(1, 1, "op1", &one);
    other.request = b"another request";
    assert!(matches!(j.append(&s, other), Err(Error::OperationConflict)));
    assert!(matches!(
        j.resolve(&s, 1, "op1", b"another request"),
        Err(Error::OperationConflict)
    ));
    assert_eq!(j.resolve(&s, 1, "never", b"x").unwrap(), None);
    // Another stream has its own operation IDs.
    j.fence(&stream(2), 1).unwrap();
    assert!(matches!(
        j.append(&stream(2), append(1, 0, "op1", &one)),
        Ok(Appended::Committed(_))
    ));
}

#[test]
fn a_decision_against_an_old_head_is_refused() {
    let (_dir, _path, mut j) = journal();
    let s = stream(1);
    j.fence(&s, 1).unwrap();
    let one = [event(b"a")];
    j.append(&s, append(1, 0, "op1", &one)).unwrap();
    for expected in [0, 2] {
        assert!(matches!(
            j.append(&s, append(1, expected, "op2", &one)),
            Err(Error::SequenceConflict { head: 1 })
        ));
    }
}

#[test]
fn a_refused_command_keeps_its_receipt() {
    let (_dir, _path, mut j) = journal();
    let s = stream(1);
    j.fence(&s, 1).unwrap();
    let first = j.append(&s, append(1, 0, "refused", &[])).unwrap();
    assert_eq!((first.receipt().head, first.receipt().events), (0, 0));
    j.append(&s, append(1, 0, "op1", &[event(b"a")])).unwrap();
    assert!(matches!(
        j.append(&s, append(1, 1, "refused", &[])).unwrap(),
        Appended::Replayed(r) if r == *first.receipt()
    ));
}

#[test]
fn a_failure_at_any_write_leaves_nothing_behind() {
    for (verb, table) in [
        ("INSERT", "events"),
        ("INSERT", "operations"),
        ("INSERT", "outbox"),
        ("UPDATE", "streams"),
    ] {
        let (_dir, path, mut j) = journal();
        let s = stream(1);
        j.fence(&s, 1).unwrap();
        raw(
            &path,
            &format!(
                "CREATE TRIGGER fail BEFORE {verb} ON {table}
                 BEGIN SELECT RAISE(ABORT,'injected'); END"
            ),
        );
        let batch = [event(b"a"), event(b"b")];
        let outbox = [b"mail".to_vec()];
        let mut request = append(1, 0, "op1", &batch);
        request.outbox = &outbox;
        assert!(
            matches!(j.append(&s, request), Err(Error::Storage(_))),
            "{table}"
        );
        assert!(j.read(&s, 0, 10).unwrap().is_empty(), "{table}");
        assert_eq!(j.resolve(&s, 1, "op1", b"op1").unwrap(), None, "{table}");
        assert!(j.pending(&s, 1, 10).unwrap().is_empty(), "{table}");
        raw(&path, "DROP TRIGGER fail");
        assert_eq!(j.append(&s, request).unwrap().receipt().head, 2, "{table}");
    }
}

#[test]
fn damaged_history_is_refused_not_skipped() {
    let unlock = "DROP TRIGGER events_no_update; DROP TRIGGER events_no_delete;";
    for damage in [
        "UPDATE events SET payload=x'00' WHERE sequence=2",
        "UPDATE events SET schema=9 WHERE sequence=2",
        "UPDATE events SET epoch=9 WHERE sequence=2",
        "UPDATE events SET operation='x' WHERE sequence=2",
        "DELETE FROM events WHERE sequence=2",
        "DELETE FROM events WHERE sequence=3",
        "UPDATE events SET sequence=9 WHERE sequence=2;
         UPDATE events SET sequence=2 WHERE sequence=3;
         UPDATE events SET sequence=3 WHERE sequence=9",
        "UPDATE streams SET head=2",
        "UPDATE streams SET digest=zeroblob(32)",
    ] {
        let (_dir, path, mut j) = journal();
        let s = stream(1);
        j.fence(&s, 1).unwrap();
        let batch = [event(b"a"), event(b"b"), event(b"c")];
        j.append(&s, append(1, 0, "op1", &batch)).unwrap();
        raw(&path, &format!("{unlock}{damage}"));
        // The page size of 3 fills exactly, so the end is still checked.
        for limit in [3, 10] {
            assert!(
                matches!(j.read(&s, 0, limit), Err(Error::CorruptHistory { .. })),
                "{damage} with limit {limit}"
            );
        }
    }
    // A page that ends before the head must not hand out a damaged event.
    let (_dir, path, mut j) = journal();
    let s = stream(1);
    j.fence(&s, 1).unwrap();
    let batch = [event(b"a"), event(b"b"), event(b"c")];
    j.append(&s, append(1, 0, "op1", &batch)).unwrap();
    raw(
        &path,
        &format!("{unlock}UPDATE events SET payload=x'00' WHERE sequence=2"),
    );
    assert_eq!(j.read(&s, 0, 1).unwrap().len(), 1);
    assert!(matches!(
        j.read(&s, 0, 2),
        Err(Error::CorruptHistory { sequence: 2 })
    ));
}

#[test]
fn stored_events_and_receipts_cannot_be_edited() {
    let (_dir, path, mut j) = journal();
    let s = stream(1);
    j.fence(&s, 1).unwrap();
    j.append(&s, append(1, 0, "op1", &[event(b"a")])).unwrap();
    let db = rusqlite::Connection::open(&path).unwrap();
    for sql in [
        "UPDATE events SET payload=x'00'",
        "DELETE FROM events",
        "UPDATE operations SET reply=x'00'",
        "DELETE FROM operations",
    ] {
        assert!(db.execute(sql, []).is_err(), "{sql}");
    }
}

#[test]
fn effects_stay_pending_until_confirmed_and_pass_to_the_new_owner() {
    let (_dir, _path, mut j) = journal();
    let s = stream(1);
    j.fence(&s, 1).unwrap();
    let one = [event(b"a")];
    let outbox = [b"first".to_vec(), b"second".to_vec()];
    let mut request = append(1, 0, "op1", &one);
    request.outbox = &outbox;
    j.append(&s, request).unwrap();
    j.append(&s, request).unwrap();
    j.fence(&s, 2).unwrap();
    let waiting = j.pending(&s, 2, 10).unwrap();
    assert_eq!(
        waiting.iter().map(|e| &e.payload).collect::<Vec<_>>(),
        [&outbox[0], &outbox[1]]
    );
    assert!(j.delivered(&s, 2, &waiting[0]).unwrap());
    assert!(j.delivered(&s, 2, &waiting[0]).unwrap());
    assert_eq!(j.pending(&s, 2, 10).unwrap(), waiting[1..]);
    let unknown = Effect {
        position: 7,
        ..waiting[0].clone()
    };
    assert!(!j.delivered(&s, 2, &unknown).unwrap());
}

#[test]
fn limits_are_refused_before_anything_is_written() {
    let (_dir, _path, mut j) = journal();
    let s = stream(1);
    assert!(matches!(
        j.append(&s, append(1, 0, "op", &[])),
        Err(Error::UnknownStream)
    ));
    assert!(matches!(j.read(&s, 0, 1), Err(Error::UnknownStream)));
    assert!(matches!(j.fence(&s, 0), Err(Error::Limit)));
    j.fence(&s, 1).unwrap();
    let long = "x".repeat(MAX_OPERATION + 1);
    let many = vec![event(b""); MAX_EVENTS + 1];
    let large = [event(&vec![0; MAX_ITEM + 1])];
    let total = vec![event(&vec![0; MAX_ITEM]); MAX_BATCH / MAX_ITEM + 1];
    for (name, request) in [
        ("empty ID", append(1, 0, "", &[])),
        ("long ID", append(1, 0, &long, &[])),
        ("negative head", append(1, -1, "op", &[])),
        ("too many events", append(1, 0, "op", &many)),
        ("large event", append(1, 0, "op", &large)),
        ("large batch", append(1, 0, "op", &total)),
    ] {
        assert!(matches!(j.append(&s, request), Err(Error::Limit)), "{name}");
    }
    assert_eq!(j.fence(&s, 1).unwrap(), 0);
    let full = vec![event(b"x"); MAX_EVENTS];
    assert!(j.append(&s, append(1, 0, "op", &full)).is_ok());
}

#[test]
fn the_last_sequence_does_not_wrap() {
    let (_dir, path, mut j) = journal();
    let s = stream(1);
    j.fence(&s, 1).unwrap();
    raw(&path, "UPDATE streams SET head=9223372036854775806");
    let two = [event(b"a"), event(b"b")];
    assert!(matches!(
        j.append(&s, append(1, i64::MAX - 1, "op", &two)),
        Err(Error::Exhausted)
    ));
    assert!(j
        .append(&s, append(1, i64::MAX - 1, "op", &two[..1]))
        .is_ok());
}

#[test]
fn streams_with_similar_names_are_separate() {
    let (_dir, _path, mut j) = journal();
    let id = |t: &str, n: &str, k| StreamId::new(t, n, "a", k).unwrap();
    let ids = [
        id("ab", "c", Key::Int(42)),
        id("a", "bc", Key::Int(42)),
        id("ab", "c", Key::Text("42".into())),
        id("ab", "c", Key::Text("*".into())),
        // The same bytes, apart from the tag that says which kind of key it is.
        id("ab", "c", Key::Text("kkkk".into())),
        id("ab", "c", Key::Int(0x0000_0004_6b6b_6b6b)),
    ];
    for (n, s) in (1i64..).zip(&ids) {
        assert_eq!(j.fence(s, n).unwrap(), 0);
        j.append(s, append(n, 0, "op", &vec![event(b"x"); n as usize]))
            .unwrap();
    }
    for (n, s) in (1i64..).zip(&ids) {
        assert_eq!(j.fence(s, n).unwrap(), n);
    }
    assert!(StreamId::new("", "n", "a", Key::Int(1)).is_err());
    assert!(StreamId::new("t", "n", "a", Key::Text("k".repeat(MAX_NAME + 1))).is_err());
}

#[test]
fn an_unrelated_database_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("other.db");
    raw(&path, "CREATE TABLE theirs(x)");
    assert!(matches!(Journal::open(&path), Err(Error::Format)));
    raw(&path, "PRAGMA user_version=2");
    assert!(matches!(Journal::open(&path), Err(Error::Format)));
}

#[test]
fn two_owners_racing_from_one_head_commit_once() {
    for _ in 0..20 {
        let (_dir, path, mut j) = journal();
        let s = stream(1);
        j.fence(&s, 1).unwrap();
        let start = std::sync::Barrier::new(4);
        let wins: usize = std::thread::scope(|scope| {
            let runs: Vec<_> = (0..4)
                .map(|n| {
                    let (path, s, start) = (&path, &s, &start);
                    scope.spawn(move || {
                        let mut j = Journal::open(path).unwrap();
                        start.wait();
                        match j.append(s, append(1, 0, &format!("op{n}"), &[event(b"x")])) {
                            Ok(_) => 1,
                            Err(Error::SequenceConflict { head: 1 }) => 0,
                            Err(e) => panic!("{e:?}"),
                        }
                    })
                })
                .collect();
            runs.into_iter().map(|r| r.join().unwrap()).sum()
        });
        assert_eq!(wins, 1);
        assert_eq!(j.read(&s, 0, 10).unwrap().len(), 1);
    }
}

fn snapshot(epoch: i64, sequence: i64, state: &[u8]) -> Snapshot {
    Snapshot {
        sequence,
        epoch,
        schema: 1,
        state: state.to_vec(),
    }
}

#[test]
fn a_snapshot_belongs_to_the_head_and_the_owner() {
    let (_dir, path, mut j) = journal();
    let s = stream(1);
    let unknown = j.save_snapshot(&s, &snapshot(1, 1, b"?"));
    assert!(matches!(unknown, Err(Error::UnknownStream)));
    assert_eq!(j.snapshot(&s).unwrap(), None);
    j.fence(&s, 1).unwrap();
    let batch = [event(b"a"), event(b"b")];
    j.append(&s, append(1, 0, "op1", &batch)).unwrap();
    for bad in [snapshot(1, 0, b""), snapshot(1, 2, &[0; MAX_ITEM + 1])] {
        assert!(matches!(j.save_snapshot(&s, &bad), Err(Error::Limit)));
    }
    for elsewhere in [1, 3] {
        let result = j.save_snapshot(&s, &snapshot(1, elsewhere, b"x"));
        assert!(matches!(result, Err(Error::SequenceConflict { head: 2 })));
    }
    let good = snapshot(1, 2, b"ab");
    j.save_snapshot(&s, &good).unwrap();
    drop(j);
    let mut j = Journal::open(&path).unwrap();
    assert_eq!(j.snapshot(&s).unwrap(), Some(good.clone()));
    assert_eq!(j.snapshot(&stream(2)).unwrap(), None);
    // It is still there, and still right, when more events follow.
    j.fence(&s, 2).unwrap();
    j.append(&s, append(2, 2, "op2", &[event(b"c")])).unwrap();
    assert_eq!(j.snapshot(&s).unwrap(), Some(good.clone()));
    assert_eq!(j.read(&s, 2, 10).unwrap().len(), 1);
    let stale = j.save_snapshot(&s, &snapshot(1, 3, b"abc"));
    assert!(matches!(stale, Err(Error::StaleEpoch { current: 2 })));
    assert_eq!(j.snapshot(&s).unwrap(), Some(good));
    let next = snapshot(2, 3, b"abc");
    j.save_snapshot(&s, &next).unwrap();
    assert_eq!(j.snapshot(&s).unwrap(), Some(next));
    assert_eq!(j.read(&s, 0, 10).unwrap().len(), 3);
}

#[test]
fn a_snapshot_that_does_not_fit_the_events_is_not_used() {
    for damage in [
        "UPDATE snapshots SET state=x'00'",
        "UPDATE snapshots SET sequence=1",
        "UPDATE snapshots SET sequence=9",
        "UPDATE snapshots SET epoch=9",
        "UPDATE snapshots SET schema=9",
        "UPDATE snapshots SET stream=(SELECT max(id) FROM streams)",
        "DROP TRIGGER events_no_update; UPDATE events SET digest=zeroblob(32) WHERE sequence=2",
    ] {
        let (_dir, path, mut j) = journal();
        for key in [1, 2] {
            j.fence(&stream(key), 1).unwrap();
            let batch = [event(b"a"), event(b"b")];
            j.append(&stream(key), append(1, 0, "op1", &batch)).unwrap();
        }
        j.save_snapshot(&stream(1), &snapshot(1, 2, b"ab")).unwrap();
        raw(&path, damage);
        for key in [1, 2] {
            assert_eq!(j.snapshot(&stream(key)).unwrap(), None, "{damage}");
        }
    }
}

#[test]
fn a_file_from_before_snapshots_gets_them() {
    let (_dir, path, mut j) = journal();
    let s = stream(1);
    j.fence(&s, 1).unwrap();
    j.append(&s, append(1, 0, "op1", &[event(b"a")])).unwrap();
    drop(j);
    raw(&path, "DROP TABLE snapshots");
    let mut j = Journal::open(&path).unwrap();
    assert_eq!(j.snapshot(&s).unwrap(), None);
    j.save_snapshot(&s, &snapshot(1, 1, b"a")).unwrap();
    assert_eq!(j.read(&s, 0, 10).unwrap().len(), 1);
}
