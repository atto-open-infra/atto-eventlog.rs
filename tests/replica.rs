//! Replicas fed the same committed commands, without any consensus code.
mod support;
use atto_eventlog::*;
use std::path::Path;
use support::{append, event, stream};

type Log = Vec<(u64, Vec<u8>)>;

fn open(path: &Path) -> Replica {
    Replica::open(path, "g").unwrap()
}

/// One of everything: owners, events, retries, refusals, gaps and effects.
fn log() -> Log {
    let (a, b) = (stream(1), stream(2));
    let outbox = [b"mail".to_vec()];
    let paid = [event(b"paid"), event(b"sent")];
    let mut first = append(2, 0, "op1", &paid);
    first.outbox = &outbox;
    let effect = Effect {
        operation: "op1".into(),
        position: 0,
        payload: vec![],
    };
    let add = |s, a| command::append(s, &a).unwrap();
    let commands = [
        vec![],
        command::acquire(&a, 0),
        add(&a, first),
        add(&a, first),
        command::acquire(&a, 0),
        command::acquire(&b, 0),
        vec![],
        add(&b, append(6, 0, "op1", &[event(b"b")])),
        command::acquire(&a, 2),
        add(&a, append(2, 2, "late", &paid)),
        add(&a, append(9, 1, "old head", &paid)),
        add(&a, append(9, 2, "refused by the rules", &[])),
        command::delivered(&a, 9, &effect),
        vec![],
    ];
    (1..).zip(commands).collect()
}

#[test]
fn every_replica_reaches_the_same_state_in_any_batch_size() {
    let dir = tempfile::tempdir().unwrap();
    let log = log();
    let mut images = vec![];
    for size in 1..=log.len() {
        let path = dir.path().join(size.to_string());
        let mut outcomes = vec![];
        for batch in log.chunks(size) {
            // Reopened every time, so nothing depends on memory.
            outcomes.extend(open(&path).apply(batch).unwrap());
        }
        let mut r = open(&path);
        assert_eq!(r.applied(), 14);
        images.push(r.image());
        use Appended::{Committed, Replayed};
        use Outcome::{Acquired, Delivered, Refused};
        assert!(
            matches!(
                &outcomes[..],
                [
                    Acquired { epoch: 2, head: 0 },
                    Outcome::Appended(Committed(_)),
                    Outcome::Appended(Replayed(_)),
                    Refused(Error::StaleEpoch { current: 2 }),
                    Acquired { epoch: 6, head: 0 },
                    Outcome::Appended(Committed(_)),
                    Acquired { epoch: 9, head: 2 },
                    Refused(Error::StaleEpoch { current: 9 }),
                    Refused(Error::SequenceConflict { head: 2 }),
                    Outcome::Appended(Committed(Receipt {
                        head: 2,
                        events: 0,
                        ..
                    })),
                    Delivered(true),
                ]
            ),
            "{outcomes:?}"
        );
        assert_eq!(r.read(&stream(1), 0, 10).unwrap().len(), 2);
        assert_eq!(r.epoch(&stream(1)).unwrap(), 9);
        assert_eq!(r.epoch(&stream(3)).unwrap(), 0);
        assert!(r.pending(&stream(1), 9, 10).unwrap().is_empty());
        let receipt = r.receipt(&stream(1), 9, "op1", b"op1").unwrap().unwrap();
        assert_eq!((receipt.head, &receipt.reply[..]), (2, &b"op1"[..]));
        assert_eq!(r.receipt(&stream(1), 9, "late", b"late").unwrap(), None);
    }
    images.dedup();
    assert_eq!(images.len(), 1);
}

#[test]
fn a_bad_batch_changes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("r");
    let log = log();
    open(&path).apply(&log[..3]).unwrap();
    let before = open(&path).image();
    let good = log[3].clone();
    let unknown = (5, vec![9, 9]);
    for bad in [
        vec![log[2].clone()],
        vec![log[4].clone()],
        vec![good.clone(), log[5].clone()],
        vec![good.clone(), unknown],
    ] {
        let failed = open(&path).apply(&bad);
        assert!(matches!(
            failed,
            Err(Error::Gap { .. } | Error::UnknownCommand { index: 5 })
        ));
        assert_eq!(open(&path).image(), before);
    }
    open(&path).apply(&log[3..]).unwrap();
}

#[test]
fn a_replica_catches_up_completely_or_not_at_all() {
    let dir = tempfile::tempdir().unwrap();
    let log = log();
    let mut source = open(&dir.path().join("source"));
    source.apply(&log).unwrap();
    let image = source.image();
    for start in [0, 1, 5, 13] {
        let path = dir.path().join(format!("from{start}"));
        let mut r = open(&path);
        r.apply(&log[..start]).unwrap();
        let before = r.image();
        assert!(!r.covers(&image).unwrap());
        let real = |after, through| source.history(after, through);
        type Damage = fn(&mut Log);
        let damages: [Damage; 5] = [
            |p| p.last_mut().unwrap().1[20] ^= 1,
            |p| drop(p.pop()),
            |p| p.push((14, vec![1])),
            |p| p.push(p[0].clone()),
            |p| p[0].0 += 1,
        ];
        // After 13 only an empty entry is missing, so there is no page to damage.
        for damage in damages.iter().filter(|_| start < 13) {
            let result = r.catch_up(&image, |after, through| {
                let mut page = real(after, through)?;
                if !page.is_empty() {
                    damage(&mut page);
                }
                Ok(page)
            });
            assert!(result.is_err());
            assert_eq!(open(&path).image(), before);
        }
        // The source disappears after its first page.
        let cut = r.catch_up(&image, |after, _| match after == start as u64 {
            true => Ok(real(after, 14)?.into_iter().take(1).collect()),
            false => Err(Error::Gap { applied: 0 }),
        });
        assert_eq!(cut.is_err(), start < 13);
        if cut.is_ok() {
            continue;
        }
        assert_eq!(open(&path).image(), before);
        // One command at a time, so that paging is used.
        r.catch_up(&image, |after, _| {
            Ok(real(after, 14)?.into_iter().take(1).collect())
        })
        .unwrap();
        assert_eq!((r.applied(), r.image()), (14, image.clone()));
        assert_eq!(open(&path).image(), image);
        r.catch_up(&image, |_, _| panic!("already there")).unwrap();
        r.apply(&[(15, command::acquire(&stream(1), 9))]).unwrap();
        assert!(r.covers(&image).unwrap());
    }
    assert!(matches!(source.history(0, 15), Err(Error::Gap { .. })));
}

#[test]
fn different_histories_are_noticed() {
    let dir = tempfile::tempdir().unwrap();
    let mut a = open(&dir.path().join("a"));
    let mut b = open(&dir.path().join("b"));
    let start = a.image();
    a.apply(&[(1, command::acquire(&stream(1), 0))]).unwrap();
    b.apply(&[(1, command::acquire(&stream(2), 0))]).unwrap();
    assert!(a.covers(&start).unwrap());
    assert!(matches!(a.covers(&b.image()), Err(Error::HistoryMismatch)));
    b.apply(&[(2, vec![])]).unwrap();
    // A replica that is behind sees the difference when it replays.
    let image = b.image();
    let result = a.catch_up(&image, |after, to| b.history(after, to));
    assert!(matches!(result, Err(Error::HistoryMismatch)));
    for bad in [&image[1..], &[2; 41], &[]] {
        assert!(matches!(a.covers(bad), Err(Error::HistoryMismatch)));
    }
    assert!(check_image(2, &image) && !check_image(1, &image) && !check_image(2, &image[..40]));
}

#[test]
fn files_cannot_change_role_or_group() {
    let dir = tempfile::tempdir().unwrap();
    let (r, j) = (dir.path().join("r"), dir.path().join("j"));
    drop(open(&r));
    drop(Journal::open(&j).unwrap());
    assert!(matches!(Journal::open(&r), Err(Error::Format)));
    assert!(matches!(Replica::open(&j, "g"), Err(Error::Format)));
    assert!(matches!(Replica::open(&r, "other"), Err(Error::Format)));
    let db = rusqlite::Connection::open(&r).unwrap();
    db.execute("INSERT INTO commits VALUES(1,x'00',x'00')", [])
        .unwrap();
    assert!(db.execute("UPDATE commits SET command=x'01'", []).is_err());
    assert!(db.execute("DELETE FROM commits", []).is_err());
}

#[test]
fn every_replica_has_the_same_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let s = stream(1);
    let snapshot = |epoch, sequence| Snapshot {
        sequence,
        epoch,
        schema: 1,
        state: b"state".to_vec(),
    };
    let save = |epoch, sequence| command::save_snapshot(&s, &snapshot(epoch, sequence)).unwrap();
    let paid = command::append(&s, &append(1, 0, "op1", &[event(b"paid")])).unwrap();
    let commands = [
        command::acquire(&s, 0),
        paid,
        save(1, 1),
        save(1, 2),
        command::acquire(&s, 1),
        save(1, 1),
    ];
    let log: Log = (1..).zip(commands).collect();
    let mut a = open(&dir.path().join("a"));
    let outcomes = a.apply(&log).unwrap();
    use Outcome::{Refused, SnapshotSaved};
    assert!(
        matches!(
            &outcomes[2..],
            [
                SnapshotSaved,
                Refused(Error::SequenceConflict { head: 1 }),
                Outcome::Acquired { epoch: 5, head: 1 },
                Refused(Error::StaleEpoch { current: 5 }),
            ]
        ),
        "{outcomes:?}"
    );
    assert_eq!(a.snapshot(&s).unwrap(), Some(snapshot(1, 1)));
    // A replica that copies the history gets it too.
    let mut b = open(&dir.path().join("b"));
    b.catch_up(&a.image(), |after, to| a.history(after, to))
        .unwrap();
    assert_eq!(b.snapshot(&s).unwrap(), Some(snapshot(1, 1)));
    assert_eq!(b.image(), a.image());
}

#[test]
fn members_change_only_in_ways_that_are_safe() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("a");
    let mut replica = open(&path);
    let node = |id: u64| Peer {
        id,
        peers: format!("h{id}:1"),
        clients: format!("h{id}:2"),
        cert: vec![id as u8],
    };
    let mut log: Log = vec![];
    let mut change = |replica: &mut Replica, add: Option<Peer>, remove| {
        let command = command::change_members(add.as_ref(), remove).unwrap();
        log.push((log.len() as u64 + 1, command));
        let outcome = replica.apply(&log[log.len() - 1..]).unwrap().remove(0);
        matches!(outcome, Outcome::MembersChanged)
    };
    let r = &mut replica;
    assert_eq!(r.members().unwrap().wanted, (1..=5).collect());
    assert!(change(r, Some(node(6)), Some(3)));
    assert!(change(r, Some(node(6)), Some(3)), "a repeat succeeds");
    let now = r.members().unwrap();
    assert_eq!(now.wanted, [1, 2, 4, 5, 6].into());
    assert_eq!(now.added, [(6, node(6))].into());
    assert_eq!(now.gone, [3].into());

    let mut moved = node(6);
    moved.peers = "elsewhere:1".into();
    for (add, remove) in [
        (Some(moved), None),
        // Never again, neither an old one nor a number that was left out.
        (Some(node(3)), None),
        (Some(node(4)), Some(5)),
        (Some(node(7)), Some(3)),
        (Some(node(7)), Some(7)),
        (None, Some(9)),
    ] {
        assert!(!change(r, add.clone(), remove), "{add:?} {remove:?}");
        assert_eq!(r.members().unwrap(), now);
    }
    assert!(change(r, Some(node(8)), None));
    assert!(change(r, Some(node(9)), None));
    assert!(!change(r, Some(node(10)), None), "eight");
    assert!(!change(r, Some(node(7)), Some(8)), "7 was skipped");
    for id in [1, 9, 2, 4] {
        assert!(change(r, None, Some(id)));
    }
    assert!(!change(r, None, Some(5)), "two");
    let end = r.members().unwrap();
    assert_eq!(end.wanted, [5, 6, 8].into());
    assert_eq!(end.added.keys().copied().collect::<Vec<_>>(), [6, 8]);

    // It is part of the history, so a new replica learns it from there.
    let mut second = open(&dir.path().join("b"));
    second
        .catch_up(&replica.image(), |after, through| {
            replica.history(after, through)
        })
        .unwrap();
    assert_eq!(second.members().unwrap(), end);
    drop(replica);
    assert_eq!(open(&path).members().unwrap(), end);
}

#[test]
fn the_level_follows_the_history_and_stops_a_version_that_is_too_old() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("r");
    let mut log = log();
    open(&path).apply(&log).unwrap();
    assert_eq!(open(&path).level(), 1);
    let snapshot = Snapshot {
        sequence: 2,
        epoch: 9,
        schema: 1,
        state: vec![],
    };
    let snapshot = command::save_snapshot(&stream(1), &snapshot).unwrap();
    log.push((15, snapshot));
    // A refused change counts too: every replica had to read it.
    log.push((16, command::change_members(None, Some(99)).unwrap()));
    let mut r = open(&path);
    for (one, level) in log[14..].iter().zip([2, 3]) {
        let unknown = (one.0 + 1, vec![9, 9]);
        assert!(r.apply(&[one.clone(), unknown]).is_err());
        assert_eq!(r.level(), level - 1, "nothing was applied");
        r.apply(std::slice::from_ref(one)).unwrap();
        assert_eq!((r.level(), open(&path).level()), (level, level));
    }
    let mut copy = open(&dir.path().join("copy"));
    copy.catch_up(&r.image(), |after, through| r.history(after, through))
        .unwrap();
    assert_eq!(copy.level(), 3);
    drop(r);
    // A version without levels wrote this file, or ran on it in between.
    let edit = |sql: &str| {
        let db = rusqlite::Connection::open(&path).unwrap();
        db.execute_batch(sql).unwrap();
    };
    edit("DROP TABLE level");
    assert_eq!(open(&path).level(), 3);
    edit("UPDATE level SET level=1,seen=14");
    assert_eq!(open(&path).level(), 3);
    // A newer version used something that this one does not know.
    let newer = command::LEVEL + 1;
    edit(&format!("UPDATE level SET level={newer}"));
    let refused = Replica::open(&path, "g");
    assert!(matches!(refused, Err(Error::TooOld { level }) if level == newer));
}

#[test]
fn a_command_for_several_streams_changes_all_or_none_on_every_replica() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = (stream(1), stream(2));
    let events = [event(b"moved")];
    let part = |stream, epoch, expected| Part {
        stream,
        epoch,
        expected,
        events: &events,
        receipt: b"ok",
        outbox: &[],
    };
    let all = |operation, request, parts: &[Part]| {
        command::append_all(operation, request, parts).unwrap()
    };
    let first = [part(&a, 1, 0), part(&b, 2, 0)];
    let good = all("op1", b"r", &first);
    // An owner that lies: one stream gets a receipt with the digest of the request
    // for both, which is stored with `op1`.
    let digest: Vec<u8> = {
        let path = dir.path().join("digest");
        let start = [
            command::acquire(&a, 0),
            command::acquire(&b, 0),
            good.clone(),
        ];
        let start: Log = (1..).zip(start).collect();
        open(&path).apply(&start).unwrap();
        let db = rusqlite::Connection::open(&path).unwrap();
        db.query_row("SELECT DISTINCT request FROM operations", [], |r| r.get(0))
            .unwrap()
    };
    let mut lie = append(1, 1, "lie", &events);
    lie.request = b"r";
    let mut lie = command::append(&a, &lie).unwrap();
    let plain = lie
        .windows(5)
        .position(|w| w == [0, 0, 0, 3, b'l'])
        .unwrap()
        + 7;
    lie[plain..plain + 32].copy_from_slice(&digest);

    let commands = [
        command::acquire(&a, 0),
        command::acquire(&b, 0),
        good.clone(),
        good,
        all("op1", b"r", &[first[1], first[0]]),
        all("op1", b"other", &first),
        all("op1", b"r", &first[..1]),
        all("op2", b"r", &[part(&a, 1, 1), part(&b, 2, 0)]),
        all("op2", b"r", &[part(&a, 1, 1), part(&b, 1, 1)]),
        all("op2", b"r", &[part(&a, 1, 1), part(&stream(3), 1, 0)]),
        lie,
        all("lie", b"r", &[part(&a, 1, 2), part(&b, 2, 1)]),
        all("op3", b"r", &[part(&a, 1, 2), part(&b, 2, 1)]),
    ];
    let log: Log = (1..).zip(commands).collect();
    let mut images = vec![];
    for size in 1..=log.len() {
        let path = dir.path().join(size.to_string());
        let mut outcomes = vec![];
        for batch in log.chunks(size) {
            outcomes.extend(open(&path).apply(batch).unwrap());
        }
        let mut r = open(&path);
        let heads = |outcome: &Outcome| match outcome {
            Outcome::AllAppended(AllAppended::Committed(all)) => (true, all[0].head, all[1].head),
            Outcome::AllAppended(AllAppended::Replayed(all)) => (false, all[0].head, all[1].head),
            other => panic!("{other:?}"),
        };
        assert_eq!(heads(&outcomes[2]), (true, 1, 1));
        assert_eq!(heads(&outcomes[3]), (false, 1, 1));
        assert_eq!(heads(&outcomes[4]), (false, 1, 1));
        assert_eq!(heads(&outcomes[12]), (true, 3, 2));
        let refused = |at: usize| match &outcomes[at] {
            Outcome::Refused(Error::Part { part, error }) => (*part, &**error),
            other => panic!("{other:?}"),
        };
        assert!(matches!(refused(5), (0, Error::OperationConflict)));
        assert!(matches!(refused(6), (0, Error::OperationConflict)));
        let sequence = refused(7);
        assert!(matches!(sequence, (1, Error::SequenceConflict { head: 1 })));
        assert!(matches!(refused(8), (1, Error::StaleEpoch { current: 2 })));
        assert!(matches!(refused(9), (1, Error::UnknownStream)));
        assert!(matches!(&outcomes[10], Outcome::Appended(_)));
        assert!(matches!(refused(11), (1, Error::OperationConflict)));
        assert_eq!(r.read(&a, 0, 10).unwrap().len(), 3);
        assert_eq!(r.read(&b, 0, 10).unwrap().len(), 2);
        assert_eq!(r.level(), 5);
        images.push(r.image());
    }
    images.dedup();
    assert_eq!(images.len(), 1);
}

#[test]
fn every_replica_keeps_the_same_promises() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = (stream(1), stream(2));
    let events = [event(b"moved")];
    let id = |name: &str| TransactionId::new(name, name.as_bytes());
    let prepare = |s, epoch, head, name| {
        command::prepare(s, &append(epoch, head, name, &events), b"home").unwrap()
    };
    let commands = [
        command::acquire(&a, 0),
        command::acquire(&b, 0),
        prepare(&a, 1, 0, "t"),
        prepare(&a, 1, 0, "t"),
        command::append(&a, &append(1, 0, "other", &events)).unwrap(),
        prepare(&a, 1, 0, "u"),
        command::commit_prepared(&b, 2, &id("t")),
        command::acquire(&a, 1),
        command::commit_prepared(&a, 1, &id("t")),
        command::commit_prepared(&a, 8, &id("t")),
        command::commit_prepared(&a, 8, &id("t")),
        command::cancel(&a, 8, &id("t"), b"no").unwrap(),
        command::cancel(&b, 2, &id("t"), b"no").unwrap(),
        prepare(&b, 2, 0, "t"),
        prepare(&b, 2, 0, "u"),
    ];
    let log: Log = (1..).zip(commands).collect();
    let mut images = vec![];
    for size in 1..=log.len() {
        let path = dir.path().join(size.to_string());
        let mut outcomes = vec![];
        for batch in log.chunks(size) {
            outcomes.extend(open(&path).apply(batch).unwrap());
        }
        use Outcome::{Followed, Prepared, Refused};
        assert!(
            matches!(
                &outcomes[2..],
                [
                    Prepared(Preparation::Waiting),
                    Prepared(Preparation::Waiting),
                    Refused(Error::Reserved),
                    Refused(Error::Reserved),
                    Refused(Error::NotPrepared),
                    Outcome::Acquired { epoch: 8, head: 0 },
                    Refused(Error::StaleEpoch { current: 8 }),
                    Followed(Receipt { head: 1, .. }),
                    Followed(Receipt { head: 1, .. }),
                    Refused(Error::OperationConflict),
                    Followed(Receipt { head: 0, .. }),
                    Prepared(Preparation::Decided(Decision::Cancelled, _)),
                    Prepared(Preparation::Waiting),
                ]
            ),
            "{outcomes:?}"
        );
        let mut r = open(&path);
        assert_eq!((r.level(), r.in_doubt(&a).unwrap()), (6, None));
        let waits = r.in_doubt(&b).unwrap().unwrap();
        assert_eq!((waits.id, &waits.home[..]), (id("u"), &b"home"[..]));
        let (decision, _) = r.decision(&a, &id("t")).unwrap().unwrap();
        assert_eq!(decision, Decision::Committed);
        images.push(r.image());
    }
    images.dedup();
    assert_eq!(images.len(), 1);

    // A node that was away gets the promise too, and so does a restored group.
    let mut source = open(&dir.path().join("1"));
    let mut copy = open(&dir.path().join("copy"));
    copy.catch_up(&source.image(), |after, through| {
        source.history(after, through)
    })
    .unwrap();
    let mut bytes = vec![];
    backup::save(&dir.path().join("1"), &mut bytes).unwrap();
    let path = dir.path().join("restored");
    backup::restore(&mut &bytes[..], &path, "g", 1).unwrap();
    for mut one in [copy, open(&path)] {
        let waits = one.in_doubt(&b).unwrap().unwrap();
        assert_eq!(Some(&waits), source.in_doubt(&b).unwrap().as_ref());
        // The next owner follows the home.
        let (at, epoch) = (one.applied(), one.epoch(&b).unwrap());
        let owner = at as i64 + 1;
        let end: Log = vec![
            (at + 1, command::acquire(&b, epoch)),
            (at + 2, command::commit_prepared(&b, owner, &waits.id)),
        ];
        let outcomes = one.apply(&end).unwrap();
        assert!(
            matches!(&outcomes[1], Outcome::Followed(Receipt { head: 1, .. })),
            "{outcomes:?}"
        );
        assert_eq!(one.in_doubt(&b).unwrap(), None);
        assert_eq!(one.read(&b, 0, 9).unwrap().len(), 1);
    }
}

#[test]
fn stale_handles_cannot_rewind_the_applied_index_or_replace_history() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("shared");
    let mut owner = open(&path);
    let mut stale = open(&path);
    let mut behind = open(&path);
    let mut catching_up = open(&path);
    owner.apply(&log()[..3]).unwrap();
    let image = owner.image();
    // An empty entry writes no command row, so the primary key cannot protect us.
    assert!(matches!(
        stale.apply(&[(1, vec![])]),
        Err(Error::HistoryMismatch)
    ));
    assert!(matches!(behind.apply(&[]), Err(Error::HistoryMismatch)));
    assert!(matches!(
        catching_up.catch_up(&image, |_, _| panic!("stale reader contacted a peer")),
        Err(Error::HistoryMismatch)
    ));
    let mut reopened = open(&path);
    assert_eq!(reopened.image(), image);
    assert_eq!(reopened.read(&stream(1), 0, 10).unwrap().len(), 2);
    reopened.apply(&log()[3..]).unwrap();
    assert_eq!(reopened.applied(), 14);
}

#[test]
fn same_index_with_a_different_digest_is_not_the_same_history() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("replica");
    let mut replica = open(&path);
    replica.apply(&log()[..3]).unwrap();
    let db = rusqlite::Connection::open(&path).unwrap();
    db.execute("UPDATE replica SET digest=zeroblob(32)", [])
        .unwrap();
    assert!(matches!(
        replica.apply(&log()[3..]),
        Err(Error::HistoryMismatch)
    ));
    assert_eq!(open(&path).applied(), 3);
}

#[test]
fn empty_entries_advance_the_fence_even_when_the_digest_does_not_change() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("empty");
    let mut stalled = open(&path);
    open(&path).apply(&[(1, vec![]), (2, vec![])]).unwrap();
    assert!(matches!(
        stalled.apply(&[(1, command::acquire(&stream(1), 0))]),
        Err(Error::HistoryMismatch)
    ));
    let fresh = open(&path);
    assert_eq!(fresh.applied(), 2);
    assert_eq!(fresh.epoch(&stream(1)).unwrap(), 0);
}
