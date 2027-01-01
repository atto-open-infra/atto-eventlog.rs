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
    let mut last = append(&mut first, old, head);
    if matches!(last, Err(Error::Unknown)) {
        // It wrote to a connection of before, so only the journal knows.
        let name = format!("op{}", head + 1);
        let found = first.resolve(old, &name, name.as_bytes());
        last = found.map(|found| panic!("{found:?}"));
    }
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
    // another one, so the nodes refuse each other's messages.
    cluster.kill(5);
    std::fs::rename(cluster.dir(5), cluster.dir(205)).unwrap();
    std::fs::rename(cluster.dir(105), cluster.dir(5)).unwrap();
    cluster.start(5);
    eventually("node 5 says so", || {
        let log = cluster.log(5);
        log.contains("is from another group").then_some(())
    });
    for head in kept + 2..kept + 20 {
        append(&mut first, epoch, head).unwrap();
    }
    assert!(cluster.running(5));
    assert_eq!(number(&cluster, 5), 0);
    // It is replaced like any lost node, and the first new ID is free again.
    let new = cluster.create(&[1, 2, 3, 4]);
    cluster.admin().change(Some(&new), Some(5)).unwrap();
    cluster.becomes(&[1, 2, 3, 4, 6]);
    cluster.reaches(6, first.client.seen());
    let mut at_six = Stream::new(cluster.client_of("acme", 6), stream("acme", 1));
    assert_eq!(payloads(&mut at_six), expected(kept + 20));
}

/// The restore that the history of a node comes from.
fn number(cluster: &Cluster, id: u64) -> u32 {
    let journal = cluster.dir(id).join("journal.db");
    let saved = atto_eventlog::backup::save(&journal, &mut vec![]).unwrap();
    atto_eventlog::backup::number(saved.index)
}

#[test]
fn old_nodes_and_restored_ones_stay_apart() {
    let mut cluster = Cluster::new(&["acme"], 16);
    let mut owner = cluster.stream("acme", 1);
    let (epoch, _) = owner.take().unwrap();
    append(&mut owner, epoch, 0).unwrap();
    let file = cluster.root.path().join("backup");
    let leader = cluster.leader(&[1, 2, 3, 4, 5]);
    backup(&cluster.dir(leader), &file).unwrap();
    // The operator restores two nodes, but the other three are still there.
    for id in [1, 2] {
        cluster.kill(id);
        new_disk(&cluster.dir(id), &cluster.dir(id + 100));
        restore(&cluster.dir(id), &file, "1").unwrap();
        cluster.start(id);
    }
    for id in 1..=5 {
        eventually("every node says so", || {
            let log = cluster.log(id);
            log.contains("is from another group").then_some(())
        });
    }
    // Three are a majority of the old group. It goes on as if two were lost.
    for head in 1..20 {
        append(&mut owner, epoch, head).unwrap();
    }
    for id in 1..=5 {
        assert!(cluster.running(id));
        assert_eq!(number(&cluster, id), (id <= 2) as u32, "node {id}");
    }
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
