//! All machines are lost, and a new group goes on from a backup.
mod support;

use atto_eventlog::{Append, Error as JournalError};
use atto_eventlog_net::{backup, restore, Error, Stream};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use support::*;

/// Not a test by itself: the others run this binary again as a node.
#[test]
fn node_process() {
    support::node_process();
}

/// Keep what an operator has for a new machine: configuration and certificates.
fn new_disk(dir: &Path, old: &Path) {
    std::fs::rename(dir, old).unwrap();
    std::fs::create_dir(dir).unwrap();
    for file in std::fs::read_dir(old).unwrap() {
        let file = file.unwrap().path();
        let kept = file.extension().is_some_and(|e| e == "der" || e == "conf");
        if kept {
            std::fs::copy(&file, dir.join(file.file_name().unwrap())).unwrap();
        }
    }
}

fn append(stream: &mut Stream, epoch: i64, head: i64) -> Result<(), Error> {
    add(stream, epoch, head, &format!("op{}", head + 1)).map(|_| ())
}

#[test]
fn a_group_that_lost_every_machine_goes_on_from_a_backup() {
    let mut cluster = Cluster::new(&["acme"], 16);
    let mut first = cluster.stream("acme", 1);
    let (old, _) = first.take().unwrap();
    for head in 0..40 {
        append(&mut first, old, head).unwrap();
    }
    cluster.reaches(4, first.client.seen());

    // The owner goes on while the backup of a running node is made.
    let file = cluster.root.path().join("backup");
    let stop = AtomicBool::new(false);
    let head = std::thread::scope(|scope| {
        let guard = Stop(&stop);
        let owner = scope.spawn(|| {
            let mut head = 40;
            while !stop.load(Ordering::Acquire) {
                append(&mut first, old, head).unwrap();
                head += 1;
            }
            head
        });
        let made = backup(&cluster.dir(4), &file).unwrap();
        assert!(made.starts_with("group accounts\nindex "), "{made}");
        std::thread::sleep(Duration::from_millis(300));
        drop(guard);
        owner.join().unwrap()
    });
    assert!(backup(&cluster.dir(4), &file).is_err());
    // A node that ran keeps its files.
    let refused = restore(&cluster.dir(4), &file, "1").unwrap_err();
    assert!(refused.contains("has files already"), "{refused}");

    for id in 1..=5 {
        cluster.kill(id);
        new_disk(&cluster.dir(id), &cluster.dir(id + 100));
    }
    let told: Vec<_> = (1..=5)
        .map(|id| restore(&cluster.dir(id), &file, "1").unwrap())
        .collect();
    assert!(told.iter().all(|one| *one == told[0]), "{told:?}");
    (1..=5).for_each(|id| cluster.start(id));

    // The old owner did not notice. It may not write, also where it stopped.
    let last = append(&mut first, old, head);
    assert!(
        matches!(last, Err(Error::Refused(JournalError::StaleEpoch { .. }))),
        "{last:?}"
    );
    let mut second = cluster.stream("acme", 1);
    let (epoch, kept) = second.take().unwrap();
    assert!(
        epoch > old && (40..head).contains(&kept),
        "{kept} of {head}"
    );
    let expected = |head| (1..=head).map(|n| format!("op{n}")).collect::<Vec<_>>();
    assert_eq!(payloads(&mut second), expected(kept));
    // A command from before the backup still has its receipt.
    assert!(matches!(
        add(&mut second, epoch, kept, "op7"),
        Ok(atto_eventlog::Appended::Replayed(_))
    ));
    // The client of before goes on too, once it takes the stream.
    append(&mut second, epoch, kept).unwrap();
    second.release(epoch).unwrap();
    let (epoch, head) = first.take().unwrap();
    assert_eq!(head, kept + 1);
    append(&mut first, epoch, head).unwrap();
    assert_eq!(payloads(&mut first), expected(kept + 2));

    // One old machine comes back in the place of a new one. Its history is
    // another one, so it gets nothing and gives nothing. It stops if the leader
    // knows that node 5 had more, and is refused otherwise.
    cluster.kill(5);
    std::fs::rename(cluster.dir(5), cluster.dir(205)).unwrap();
    std::fs::rename(cluster.dir(105), cluster.dir(5)).unwrap();
    cluster.start(5);
    eventually("node 5 says so", || {
        let log = cluster.log(5);
        let refused = log.contains("refused: Journal(HistoryMismatch)");
        let stopped = log.contains("is out of range") && !cluster.running(5);
        (refused || stopped).then_some(())
    });
    for head in kept + 2..kept + 20 {
        append(&mut first, epoch, head).unwrap();
    }
    let journal = cluster.dir(5).join("journal.db");
    let mut history = vec![];
    let old = atto_eventlog::backup::save(&journal, &mut history).unwrap();
    assert!(old.index < 1 << 44);
    // It is replaced like any lost node, and the first new ID is free again.
    let new = cluster.create(&[1, 2, 3, 4]);
    cluster.admin().change(Some(&new), Some(5)).unwrap();
    cluster.becomes(&[1, 2, 3, 4, 6]);
    cluster.reaches(6, first.client.seen());
    let mut at_six = Stream::new(cluster.client_of("acme", 6), stream("acme", 1));
    assert_eq!(payloads(&mut at_six), expected(kept + 20));
}

/// How long it takes, for information. Run with `--release --ignored --nocapture`.
#[test]
#[ignore]
fn speed() {
    use atto_eventlog::{command, Event, Replica};
    let dir = tempfile::tempdir().unwrap();
    let (node, new) = (dir.path().join("node"), dir.path().join("new"));
    std::fs::create_dir(&node).unwrap();
    let mut replica = Replica::open(node.join("journal.db"), "accounts").unwrap();
    replica
        .apply(&[(1, command::acquire(&stream("acme", 1), 0))])
        .unwrap();
    const ALL: u64 = 200_000;
    for start in (0..ALL).step_by(1000) {
        let one = |head: u64| {
            let operation = format!("op{head}");
            let event = Event {
                kind: 1,
                schema: 1,
                payload: vec![7; 200],
            };
            let append = Append {
                epoch: 1,
                expected: head as i64,
                operation: &operation,
                request: b"r",
                events: &[event],
                receipt: b"ok",
                outbox: &[],
            };
            (
                head + 2,
                command::append(&stream("acme", 1), &append).unwrap(),
            )
        };
        replica
            .apply(&(start..start + 1000).map(one).collect::<Vec<_>>())
            .unwrap();
    }
    let file = dir.path().join("backup");
    let began = std::time::Instant::now();
    backup(&node, &file).unwrap();
    let size = std::fs::metadata(&file).unwrap().len() >> 20;
    eprintln!(
        "backup of {ALL} commands, {size} MiB: {:?}",
        began.elapsed()
    );
    let began = std::time::Instant::now();
    let mut input = std::io::BufReader::new(std::fs::File::open(&file).unwrap());
    atto_eventlog::backup::restore(&mut input, &new, "accounts", 1).unwrap();
    eprintln!("restore: {:?}", began.elapsed());
}
