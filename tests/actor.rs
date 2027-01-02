mod support;
use atto_eventlog::{
    actor::{Actor, Admission::*, Call, Grant},
    Appended, Error, Journal, MAX_ITEM,
};
use std::path::Path;
use support::{event, stream};

const A: Grant = Grant {
    directory: 17,
    incarnation: 7,
};
const B: Grant = Grant {
    directory: 41,
    incarnation: 7,
};
const ONE: Call = Call {
    sender: 1,
    session: 3,
    number: 1,
};
const TWO: Call = Call { sender: 2, ..ONE };
const NEXT: Call = Call { number: 2, ..ONE };

fn fresh(p: &Path) -> Actor {
    let mut a = Actor::provision(p, stream(1), A, 2).unwrap();
    assert!(matches!(a.admit(A, ONE, b"+"), Err(Error::Reserved)));
    assert_eq!(a.recover(|_| panic!()).unwrap(), A);
    a
}

#[test]
fn takeover_fences_inflight_work_before_replay_and_preserves_mail() {
    let d = tempfile::tempdir().unwrap();
    let p = &d.path().join("a");
    let mut a = fresh(p);
    assert_eq!(a.admit(A, ONE, b"+").unwrap(), Queued);
    assert_eq!(a.admit(A, ONE, b"+").unwrap(), Pending);
    assert_eq!(a.admit(A, TWO, b"-").unwrap(), Queued);
    let mut b = Actor::take_over(p, stream(1), B).unwrap();
    assert!(matches!(
        a.complete(ONE, 0, b"+", &[], b"ok", &[]),
        Err(Error::StaleEpoch { .. })
    ));
    assert!(matches!(a.next_after(0), Err(Error::StaleEpoch { .. })));
    assert!(matches!(b.next_after(0), Err(Error::Reserved)));
    assert_eq!(b.recover(|_| panic!()).unwrap(), B);
    assert!(matches!(
        b.admit(A, ONE, b"+"),
        Err(Error::StaleEpoch { .. })
    ));
    assert_eq!(b.next_after(0).unwrap(), Some((ONE, b"+".to_vec())));
    assert_eq!(b.next_after(1).unwrap(), Some((TWO, b"-".to_vec())));
    assert!(matches!(
        b.complete(ONE, 0, b"-", &[], b"ok", &[]),
        Err(Error::OperationConflict)
    ));
    b.complete(ONE, 0, b"+", &[event(b"incr")], b"yes", &[])
        .unwrap();
    assert!(matches!(
        b.complete(TWO, 0, b"-", &[event(b"decr")], b"no", &[]),
        Err(Error::SequenceConflict { head: 1 })
    ));
    assert_eq!(b.next_after(0).unwrap().unwrap().0, TWO);
    for bad in [
        A,
        B,
        Grant {
            incarnation: 8,
            ..B
        },
    ] {
        assert!(matches!(
            Actor::take_over(p, stream(1), bad),
            Err(Error::StaleEpoch { .. })
        ));
    }
}

#[test]
fn replay_checks_fence_again_even_if_the_head_is_unchanged() {
    let d = tempfile::tempdir().unwrap();
    let p = &d.path().join("a");
    let mut a = fresh(p);
    a.admit(A, ONE, b"+").unwrap();
    a.complete(ONE, 0, b"+", &[event(b"one")], b"yes", &[])
        .unwrap();
    let mut b = Actor::take_over(p, stream(1), B).unwrap();
    let result = b.recover(|_| {
        Actor::take_over(p, stream(1), Grant { directory: 42, ..B })?;
        Ok(())
    });
    assert!(matches!(result, Err(Error::StaleEpoch { .. })));
    assert!(matches!(b.admit(B, NEXT, b""), Err(Error::Reserved)));
}

#[test]
fn acknowledged_retirement_bounds_receipts_without_resurrecting_a_call() {
    let d = tempfile::tempdir().unwrap();
    let p = &d.path().join("a");
    let mut a = fresh(p);
    for number in 1..=128 {
        let call = Call { number, ..ONE };
        assert_eq!(a.admit(A, call, b"add").unwrap(), Queued);
        assert!(!a.retire(call).unwrap());
        a.complete(
            call,
            number - 1,
            b"add",
            &[event(b"one")],
            b"ok",
            &[vec![2]],
        )
        .unwrap();
        assert!(!a.retire(call).unwrap());
        let delivery = a.pending(1).unwrap().pop().unwrap();
        assert!(a.delivered(&delivery).unwrap());
        assert!(a.retire(call).unwrap());
        assert!(!a.retire(call).unwrap());
        assert_eq!(a.admit(A, call, b"add").unwrap(), Retired);
        assert!(a.complete(call, number, b"add", &[], b"", &[]).is_err());
    }
    let db = rusqlite::Connection::open(p).unwrap();
    for (table, count) in [
        ("events", 128),
        ("operations", 0),
        ("outbox", 0),
        ("lanes", 1),
    ] {
        let actual: i64 = db
            .query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))
            .unwrap();
        assert_eq!(actual, count);
    }
    let mut b = Actor::take_over(p, stream(1), B).unwrap();
    let mut n = 0;
    b.recover(|_| {
        n += 1;
        Ok(())
    })
    .unwrap();
    assert_eq!(n, 128);
    assert_eq!(b.admit(B, ONE, b"add").unwrap(), Retired);
    assert_eq!(
        b.admit(B, Call { session: 4, ..ONE }, b"add").unwrap(),
        Queued
    );
    assert_eq!(
        b.admit(B, Call { number: 129, ..ONE }, b"add").unwrap(),
        Retired
    );
}

#[test]
fn backpressure_and_conflicting_retries_leave_original_work_intact() {
    let d = tempfile::tempdir().unwrap();
    let p = &d.path().join("a");
    let mut a = fresh(p);
    assert_eq!(a.admit(A, NEXT, b"").unwrap(), Gap);
    assert!(matches!(
        a.admit(A, ONE, &vec![0; MAX_ITEM + 1]),
        Err(Error::Limit)
    ));
    assert_eq!(a.admit(A, ONE, b"+").unwrap(), Queued);
    assert_eq!(a.admit(A, TWO, b"+").unwrap(), Queued);
    assert!(matches!(
        a.admit(A, ONE, b"-"),
        Err(Error::OperationConflict)
    ));
    assert_eq!(a.admit(A, NEXT, b"-").unwrap(), Busy);
    assert_eq!(a.admit(A, Call { sender: 3, ..ONE }, b"-").unwrap(), Busy);
    assert_eq!(a.admit(A, Call { session: 4, ..ONE }, b"-").unwrap(), Busy);
    a.complete(ONE, 0, b"+", &[], b"refused", &[]).unwrap();
    assert!(matches!(a.admit(A,ONE,b"+"),Ok(Replayed(r)) if r.reply==b"refused"));
    assert!(a.retire(ONE).unwrap());
    assert_eq!(a.admit(A, Call { number: 3, ..ONE }, b"-").unwrap(), Gap);
    assert_eq!(a.admit(A, NEXT, b"-").unwrap(), Queued);
}

#[test]
fn snapshot_replays_only_the_suffix_and_rejects_a_stale_writer() {
    let d = tempfile::tempdir().unwrap();
    let p = &d.path().join("a");
    let mut a = fresh(p);
    a.admit(A, ONE, b"one").unwrap();
    a.complete(ONE, 0, b"one", &[event(b"1")], b"1", &[])
        .unwrap();
    a.checkpoint(1, 7, vec![1]).unwrap();
    a.admit(A, TWO, b"two").unwrap();
    a.complete(TWO, 1, b"two", &[event(b"2")], b"2", &[])
        .unwrap();
    assert!(matches!(
        a.checkpoint(1, 7, vec![1]),
        Err(Error::SequenceConflict { .. })
    ));
    let mut b = Actor::take_over(p, stream(1), B).unwrap();
    assert!(matches!(
        a.checkpoint(2, 7, vec![2]),
        Err(Error::StaleEpoch { .. })
    ));
    let mut seen = Vec::new();
    b.recover_from(
        |s| {
            assert_eq!(s.state, [1]);
            Ok(s.schema == 7)
        },
        |e| {
            seen.push(e.sequence);
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(seen, [2]);
    let mut c = Actor::take_over(p, stream(1), Grant { directory: 42, ..B }).unwrap();
    let mut all = Vec::new();
    c.recover_from(
        |_| Ok(false),
        |e| {
            all.push(e.sequence);
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(all, [1, 2]);
}

#[test]
fn a_failed_outbox_insert_rolls_back_everything_except_admission() {
    let d = tempfile::tempdir().unwrap();
    let p = &d.path().join("a");
    let mut a = fresh(p);
    a.admit(A, ONE, b"+").unwrap();
    let db = rusqlite::Connection::open(p).unwrap();
    db.execute_batch(
        "CREATE TRIGGER stop BEFORE INSERT ON outbox BEGIN SELECT RAISE(ABORT,'full'); END;",
    )
    .unwrap();
    assert!(a
        .complete(ONE, 0, b"+", &[event(b"x")], b"yes", &[vec![0]])
        .is_err());
    db.execute_batch("DROP TRIGGER stop").unwrap();
    let mut b = Actor::take_over(p, stream(1), B).unwrap();
    b.recover(|_| panic!()).unwrap();
    assert_eq!(b.admit(B, ONE, b"+").unwrap(), Pending);
    assert!(b.pending(10).unwrap().is_empty());
    assert!(matches!(
        b.complete(ONE, 0, b"+", &[event(b"x")], b"yes", &[vec![0]]),
        Ok(Appended::Committed(_))
    ));
}

#[test]
fn missing_and_other_formats_are_never_reprovisioned() {
    let d = tempfile::tempdir().unwrap();
    let p = &d.path().join("a");
    assert!(Actor::take_over(p, stream(1), B).is_err());
    assert!(!p.exists());
    let _a = fresh(p);
    assert!(matches!(Journal::open(p), Err(Error::Format)));
    assert!(Actor::provision(p, stream(1), A, 2).is_err());
    let other = d.path().join("other");
    Journal::open(&other).unwrap();
    assert!(matches!(
        Actor::provision(other, stream(1), A, 2),
        Err(Error::Format)
    ));
}

/// Parent kills this process after the requested durable boundary.
#[test]
fn actor_writer_process() {
    let Some(path) = std::env::var_os("ATTO_ACTOR_STATE_TEST_PATH") else {
        return;
    };
    let mut a = fresh(Path::new(&path));
    assert_eq!(a.admit(A, ONE, b"+").unwrap(), Queued);
    if std::env::var_os("ATTO_ACTOR_STATE_TEST_COMMIT").is_some() {
        a.complete(ONE, 0, b"+", &[event(b"one")], b"answer", &[vec![42]])
            .unwrap();
    }
    println!("CUT");
    std::io::Write::flush(&mut std::io::stdout()).unwrap();
    loop {
        std::thread::park();
    }
}

#[test]
fn killed_before_commit_or_before_reply_always_recovers_one_effect() {
    use std::io::{BufRead, BufReader};
    use std::process::{Command, Stdio};
    for committed in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = &dir.path().join("actor");
        let mut cmd = Command::new(std::env::current_exe().unwrap());
        cmd.args(["actor_writer_process", "--exact", "--nocapture"])
            .env("ATTO_ACTOR_STATE_TEST_PATH", path)
            .env_remove("ATTO_ACTOR_STATE_TEST_COMMIT")
            .stdout(Stdio::piped());
        if committed {
            cmd.env("ATTO_ACTOR_STATE_TEST_COMMIT", "yes");
        }
        let mut child = cmd.spawn().unwrap();
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        assert!(lines.any(|line| line.unwrap().ends_with("CUT")));
        child.kill().unwrap();
        assert!(!child.wait().unwrap().success());
        let mut b = Actor::take_over(path, stream(1), B).unwrap();
        let mut seen = 0;
        b.recover(|e| {
            seen += 1;
            assert_eq!(e.event.payload, b"one");
            Ok(())
        })
        .unwrap();
        assert_eq!(seen, usize::from(committed));
        assert_eq!(b.pending(5).unwrap().len(), seen);
        if committed {
            assert!(matches!(b.admit(B,ONE,b"+"),Ok(Replayed(r)) if r.reply==b"answer"));
            assert!(b.next_after(0).unwrap().is_none());
        } else {
            assert_eq!(b.next_after(0).unwrap().unwrap().0, ONE);
            assert_eq!(b.admit(B, ONE, b"+").unwrap(), Pending);
        }
        let reply = b
            .complete(ONE, 0, b"+", &[event(b"one")], b"answer", &[vec![42]])
            .unwrap();
        assert_eq!(matches!(reply, Appended::Replayed(_)), committed);
        assert_eq!(reply.receipt().head, 1);
        let effects = b.pending(5).unwrap();
        assert_eq!(effects.len(), 1);
        let mut c = Actor::take_over(path, stream(1), Grant { directory: 42, ..B }).unwrap();
        c.recover(|e| {
            assert_eq!(e.sequence, 1);
            Ok(())
        })
        .unwrap();
        assert_eq!(c.pending(5).unwrap(), effects);
        assert!(b.delivered(&effects[0]).is_err());
        assert!(b.retire(ONE).is_err());
        assert!(c.delivered(&effects[0]).unwrap());
        assert!(c.retire(ONE).unwrap());
        assert_eq!(
            c.admit(Grant { directory: 42, ..B }, ONE, b"+").unwrap(),
            Retired
        );
    }
}

#[test]
fn grants_and_effects_are_bound_to_their_stream() {
    let dir = tempfile::tempdir().unwrap();
    let path = &dir.path().join("actor");
    let mut a = fresh(path);
    let mut b = Actor::provision(path, stream(2), A, 2).unwrap();
    b.recover(|_| panic!()).unwrap();
    for owner in [&mut a, &mut b] {
        assert_eq!(owner.admit(A, ONE, b"+").unwrap(), Queued);
        owner
            .complete(ONE, 0, b"+", &[event(b"one")], b"yes", &[vec![42]])
            .unwrap();
    }
    let first = a.pending(1).unwrap().pop().unwrap();
    assert!(matches!(b.delivered(&first), Err(Error::OperationConflict)));
    assert_eq!(b.pending(1).unwrap().len(), 1);
}

#[test]
fn competing_claims_accept_only_one_owner_per_directory_epoch() {
    use std::sync::{Arc, Barrier};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("actor");
    let mut old = fresh(&path);
    let ready = Arc::new(Barrier::new(2));
    let threads = [3, 4].map(|incarnation| {
        let path = path.clone();
        let ready = ready.clone();
        std::thread::spawn(move || {
            ready.wait();
            Actor::take_over(path, stream(1), Grant { incarnation, ..B })
        })
    });
    let results = threads.map(|t| t.join().unwrap());
    assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
    assert_eq!(
        results
            .iter()
            .filter(|r| matches!(r, Err(Error::StaleEpoch { current: 41 })))
            .count(),
        1
    );
    assert!(matches!(
        old.admit(A, ONE, b"+"),
        Err(Error::StaleEpoch { .. })
    ));
}

#[test]
fn diagnostic_snapshot_tracks_the_two_epochs_and_mailbox_pressure() {
    use atto_eventlog::actor::Status;
    let dir = tempfile::tempdir().unwrap();
    let path = &dir.path().join("actor");
    let mut a = fresh(path);
    a.admit(A, ONE, b"+").unwrap();
    a.admit(A, TWO, b"next").unwrap();
    a.complete(ONE, 0, b"+", &[event(b"one")], b"yes", &[vec![42]])
        .unwrap();
    let mut b = Actor::take_over(path, stream(1), B).unwrap();
    assert!(matches!(a.status(), Err(Error::StaleEpoch { .. })));
    b.recover(|_| Ok(())).unwrap();
    assert_eq!(
        b.status().unwrap(),
        Status {
            route: B,
            journal_epoch: 2,
            event_head: 1,
            capacity: 2,
            senders: 2,
            queued: 1,
            receipts: 1,
            undelivered: 1
        }
    );
}
