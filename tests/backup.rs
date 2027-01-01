//! Backups, and replicas that go on from them.
mod support;
use atto_eventlog::{backup, *};
use std::path::{Path, PathBuf};
use support::{append, event, stream};

fn outbox() -> Vec<Vec<u8>> {
    vec![b"first".to_vec(), b"second".to_vec()]
}

fn effect(position: i64) -> Effect {
    Effect {
        operation: "op1".into(),
        position,
        payload: vec![],
    }
}

/// Two streams with owners, effects, a snapshot, other members, empty entries.
fn commands() -> Vec<Vec<u8>> {
    let (a, b) = (stream(1), stream(2));
    let outbox = outbox();
    let mut first = append(1, 0, "op1", &[]);
    let events = [event(b"one"), event(b"two")];
    (first.events, first.outbox) = (&events, &outbox);
    let snapshot = Snapshot {
        sequence: 2,
        epoch: 1,
        schema: 1,
        state: b"two".to_vec(),
    };
    let six = Peer {
        id: 6,
        peers: "h:1".into(),
        clients: "h:2".into(),
        cert: vec![1],
    };
    vec![
        command::acquire(&a, 0),
        command::append(&a, &first).unwrap(),
        vec![],
        command::acquire(&b, 0),
        command::append(&b, &append(4, 0, "b", &[event(b"b")])).unwrap(),
        command::delivered(&a, 1, &effect(0)),
        command::save_snapshot(&a, &snapshot).unwrap(),
        command::append(&a, &append(1, 7, "refused", &events)).unwrap(),
        command::change_members(Some(&six), Some(3)).unwrap(),
        vec![],
    ]
}

fn replica(path: &Path) -> Replica {
    let mut replica = Replica::open(path, "g").unwrap();
    let log: Vec<_> = (1..).zip(commands()).collect();
    replica.apply(&log).unwrap();
    replica
}

fn saved(dir: &Path) -> Vec<u8> {
    let _source = replica(&dir.join("source"));
    let mut bytes = vec![];
    backup::save(&dir.join("source"), &mut bytes).unwrap();
    bytes
}

fn restore(bytes: &[u8], path: &Path, number: u32) -> Result<backup::Restored> {
    backup::restore(&mut &bytes[..], path, "g", number)
}

#[test]
fn a_restored_group_has_everything_except_the_owners() {
    let dir = tempfile::tempdir().unwrap();
    let mut old = replica(&dir.path().join("source"));
    let mut bytes = vec![];
    // The node still has the file open.
    let made = backup::save(&dir.path().join("source"), &mut bytes).unwrap();
    assert_eq!((&made.group[..], made.index), ("g", 10));
    let path = dir.path().join("new");
    let restored = restore(&bytes, &path, 1).unwrap();
    assert_eq!(restored.backup, made);

    let mut new = Replica::open(&path, "g").unwrap();
    assert!(new.covers(&restored.image).unwrap() && new.covers(&old.image()).unwrap());
    assert!(check_image(restored.index, &restored.image));
    assert_eq!(new.applied(), restored.index);
    assert_eq!(new.level(), command::LEVEL);
    for key in [1, 2] {
        let events = new.read(&stream(key), 0, 10).unwrap();
        assert!(!events.is_empty());
        assert_eq!(events, old.read(&stream(key), 0, 10).unwrap());
    }
    let snapshot = new.snapshot(&stream(1)).unwrap();
    assert!(snapshot.is_some());
    assert_eq!(snapshot, old.snapshot(&stream(1)).unwrap());

    // The owner of before can do nothing until it takes the stream again.
    let epoch = restored.index as i64;
    assert_eq!(new.epoch(&stream(1)).unwrap(), epoch);
    let late = append(1, 2, "late", &[]);
    let commands = [
        command::append(&stream(1), &late).unwrap(),
        command::delivered(&stream(1), 1, &effect(1)),
        command::acquire(&stream(1), 1),
        command::acquire(&stream(1), epoch),
    ];
    let log: Vec<_> = (restored.index + 1..).zip(commands).collect();
    let outcomes = new.apply(&log).unwrap();
    for refused in &outcomes[..3] {
        let Outcome::Refused(Error::StaleEpoch { current }) = refused else {
            panic!("{refused:?}");
        };
        assert_eq!(*current, epoch);
    }
    let taken = epoch + 4;
    assert!(matches!(outcomes[3], Outcome::Acquired { epoch, head: 2 } if epoch == taken));
    // Then it has its receipts and the effect that is left.
    let receipt = new.receipt(&stream(1), taken, "op1", b"op1").unwrap();
    assert_eq!(receipt.unwrap().head, 2);
    let pending = new.pending(&stream(1), taken, 10).unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].payload, b"second");

    // It begins with the first five nodes, and can add the next one.
    assert_eq!(new.members().unwrap().wanted, (1..=5).collect());
    assert!(new.members().unwrap().gone.is_empty());
}

#[test]
fn all_nodes_restore_the_same_and_the_next_one_copies_it() {
    let dir = tempfile::tempdir().unwrap();
    let bytes = saved(dir.path());
    let at = |name: &str| dir.path().join(name);
    let one = restore(&bytes, &at("1"), 1).unwrap();
    assert_eq!(restore(&bytes, &at("2"), 1).unwrap(), one);

    let source = Replica::open(at("1"), "g").unwrap();
    let mut empty = Replica::open(at("6"), "g").unwrap();
    empty
        .catch_up(&one.image, |after, through| source.history(after, through))
        .unwrap();
    assert_eq!(empty.image(), one.image);
    assert_eq!(empty.epoch(&stream(1)).unwrap(), one.index as i64);

    // A node of the old group that went on without the others is refused.
    let mut old = Replica::open(at("source"), "g").unwrap();
    old.apply(&[(11, command::acquire(&stream(3), 0))]).unwrap();
    let before = old.image();
    let copied = old.catch_up(&one.image, |after, through| source.history(after, through));
    assert!(matches!(copied, Err(Error::HistoryMismatch)));
    assert_eq!(old.image(), before);
}

#[test]
fn every_restore_goes_on_far_after_the_one_before() {
    let dir = tempfile::tempdir().unwrap();
    let bytes = saved(dir.path());
    let at = |name: &str| dir.path().join(name);
    assert!(matches!(
        restore(&bytes, &at("0"), 0),
        Err(Error::Backup(_))
    ));
    assert!(matches!(
        restore(&bytes, &at("0"), u32::MAX),
        Err(Error::Backup(_))
    ));
    let first = restore(&bytes, &at("1"), 1).unwrap();
    // The first one was given up, and the same backup is used again.
    let second = restore(&bytes, &at("2"), 2).unwrap();
    assert!(second.index - first.index > 1 << 40);

    let mut replica = Replica::open(at("1"), "g").unwrap();
    replica.apply(&[(first.index + 1, vec![])]).unwrap();
    let mut again = vec![];
    backup::save(&at("1"), &mut again).unwrap();
    assert!(matches!(
        restore(&again, &at("0"), 1),
        Err(Error::Backup(_))
    ));
    let third = restore(&again, &at("3"), 3).unwrap();
    assert!(third.index > second.index);
    let found = Replica::open(at("3"), "g").unwrap();
    assert_eq!(found.epoch(&stream(1)).unwrap(), third.index as i64);
}

#[test]
fn a_damaged_backup_is_never_restored() {
    let dir = tempfile::tempdir().unwrap();
    let good = saved(dir.path());
    let mut number = 0;
    let mut fails = |bytes: &[u8], what: &str| {
        number += 1;
        let path: PathBuf = dir.path().join(format!("bad{number}"));
        let result = restore(bytes, &path, 1);
        assert!(result.is_err(), "{what}");
    };
    for length in (0..good.len()).step_by(7).chain([good.len() - 1]) {
        fails(&good[..length], &format!("cut at {length}"));
    }
    for at in (0..good.len()).step_by(5) {
        let mut bytes = good.clone();
        bytes[at] ^= 1;
        fails(&bytes, &format!("changed at {at}"));
    }
    fails(&[&good[..], &[0]].concat(), "longer by a byte");
    let more = [&11u64.to_be_bytes()[..], &2u32.to_be_bytes(), &[1, 6]].concat();
    fails(&[&good[..], &more].concat(), "longer by a command");

    let path = dir.path().join("new");
    let other = backup::restore(&mut &good[..], &path, "h", 1);
    assert!(matches!(other, Err(Error::Backup(_))));
    assert!(!path.exists());
    restore(&good, &path, 1).unwrap();
    // Never over a journal that is there.
    let before = Replica::open(&path, "g").unwrap().image();
    assert!(matches!(restore(&good, &path, 2), Err(Error::Backup(_))));
    assert_eq!(Replica::open(&path, "g").unwrap().image(), before);
}

#[test]
fn a_damaged_journal_gives_no_backup() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("source");
    drop(replica(&path));
    let db = rusqlite::Connection::open(&path).unwrap();
    db.execute_batch(
        "DROP TRIGGER commits_no_update;
         UPDATE commits SET command=X'0106' WHERE idx=5;",
    )
    .unwrap();
    let result = backup::save(&path, &mut vec![]);
    assert!(matches!(result, Err(Error::HistoryMismatch)));
    // A file with no group in it, and no file at all.
    let plain = dir.path().join("plain");
    drop(Journal::open(&plain).unwrap());
    assert!(matches!(
        backup::save(&plain, &mut vec![]),
        Err(Error::Format)
    ));
    let none = dir.path().join("none");
    assert!(backup::save(&none, &mut vec![]).is_err() && !none.exists());
}

#[test]
fn a_backup_taken_while_the_node_writes_is_one_moment_of_it() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("source");
    let mut node = Replica::open(&path, "g").unwrap();
    node.apply(&[(1, command::acquire(&stream(1), 0))]).unwrap();
    let done = std::sync::atomic::AtomicBool::new(false);
    // Each round copies everything. Without a limit, a fast writer would add more in
    // each round than in all before it.
    let allowed = std::sync::atomic::AtomicI64::new(300);
    std::thread::scope(|scope| {
        let writer = scope.spawn(|| {
            let mut head = 0;
            while !done.load(std::sync::atomic::Ordering::Acquire) {
                if head >= allowed.load(std::sync::atomic::Ordering::Acquire) {
                    std::thread::yield_now();
                    continue;
                }
                let operation = format!("op{head}");
                let payload = [event(operation.as_bytes())];
                let one = append(1, head, &operation, &payload);
                let bytes = command::append(&stream(1), &one).unwrap();
                node.apply(&[(head as u64 + 2, bytes)]).unwrap();
                node.pack(3, 4).unwrap();
                head += 1;
            }
        });
        struct Stop<'a>(&'a std::sync::atomic::AtomicBool);
        impl Drop for Stop<'_> {
            fn drop(&mut self) {
                self.0.store(true, std::sync::atomic::Ordering::Release);
            }
        }
        let _stop = Stop(&done);
        let mut last = 1;
        for n in 0..10 {
            let (made, bytes) = loop {
                let mut bytes = vec![];
                let made = backup::save(&path, &mut bytes).unwrap();
                if made.index > last {
                    break (made, bytes);
                }
                assert!(!writer.is_finished(), "the writer failed");
                std::thread::yield_now();
            };
            last = made.index;
            allowed.store(last as i64 + 300, std::sync::atomic::Ordering::Release);
            let new = dir.path().join(n.to_string());
            restore(&bytes, &new, 1).unwrap();
            let mut new = Replica::open(&new, "g").unwrap();
            let end = new.read(&stream(1), made.index as i64 - 2, 10).unwrap();
            assert_eq!(end.len(), 1, "events after the last one at {}", made.index);
        }
    });
}
