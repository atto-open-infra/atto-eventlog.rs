//! Nodes without disk space: refused in time, and repaired without a stop.
mod support;

use atto_eventlog::{Append, Decision, TransactionId};
use atto_eventlog_net::{Error, Stream};
use std::time::Duration;
use support::*;

/// Not a test by itself: the others run this binary again as a node.
#[test]
fn node_process() {
    support::node_process();
}

/// Restart the node with a reserve that no disk has, or without one.
fn reserve(cluster: &mut Cluster, id: u64, line: &str) {
    let conf = cluster.dir(id).join("node.conf");
    let text = std::fs::read_to_string(&conf).unwrap();
    let kept = text.lines().filter(|line| !line.starts_with("reserve"));
    let text: Vec<&str> = kept.chain([line]).collect();
    std::fs::write(conf, text.join("\n") + "\n").unwrap();
    cluster.kill(id);
    cluster.start(id);
    cluster.reaches(id, 1);
}

const TOO_MUCH: &str = "reserve 1000000000000";

#[test]
fn a_group_without_room_refuses_work_and_goes_on_after_a_repair() {
    let mut cluster = Cluster::new(&["acme"], 16);
    let mut owner = cluster.stream("acme", 1);
    let (epoch, mut head) = owner.take().unwrap();
    let mut write = |owner: &mut Stream| {
        let done = add(owner, epoch, head, &format!("op{head}"))?;
        head = done.receipt().head;
        Ok::<_, Error>(())
    };

    // Two without room are no reason to stop.
    reserve(&mut cluster, 1, TOO_MUCH);
    reserve(&mut cluster, 2, TOO_MUCH);
    eventually("a note", || {
        cluster
            .log(1)
            .contains("almost no space left")
            .then_some(())
    });
    for _ in 0..70 {
        write(&mut owner).unwrap();
        std::thread::sleep(Duration::from_millis(100));
    }

    reserve(&mut cluster, 3, TOO_MUCH);
    let refused = eventually("a refusal", || write(&mut owner).err());
    assert!(
        matches!(&refused, Error::Full(nodes) if *nodes == [1, 2, 3]),
        "{refused:?}"
    );
    // It says so at once, and also to somebody who wants to own a stream.
    assert!(matches!(write(&mut owner), Err(Error::Full(_))));
    let mut other = cluster.stream("acme", 2);
    assert!(matches!(other.take(), Err(Error::Full(_))));
    // The owner keeps its stream, and everything can be read.
    owner.renew(epoch).unwrap();
    let stored = payloads(&mut owner).len();
    assert!(stored >= 70, "{stored}");
    assert!((1..=5).all(|id| cluster.running(id)));

    // A new node with room takes the place of one without.
    let new = cluster.create(&[1, 2, 3, 4, 5]);
    cluster.admin().change(Some(&new), Some(3)).unwrap();
    eventually("room again", || write(&mut owner).ok());
    assert_eq!(payloads(&mut owner).len(), stored + 1);
}

#[test]
fn a_node_that_has_room_again_counts_again() {
    let mut cluster = Cluster::new(&["acme"], 16);
    let mut owner = cluster.stream("acme", 1);
    let (epoch, _) = owner.take().unwrap();
    for id in [3, 4, 5] {
        reserve(&mut cluster, id, TOO_MUCH);
    }
    let mut head = 0;
    let without = eventually("a refusal", || {
        match add(&mut owner, epoch, head, &format!("op{head}")) {
            Ok(done) => {
                head = done.receipt().head;
                None
            }
            Err(Error::Full(nodes)) => Some(nodes),
            Err(other) => panic!("{other:?}"),
        }
    });
    assert_eq!(without, [3, 4, 5]);
    reserve(&mut cluster, 4, "reserve 1");
    eventually("room again", || {
        add(&mut owner, epoch, head, &format!("op{head}")).ok()
    });
}

#[test]
fn a_group_without_room_still_ends_a_transaction() {
    let mut cluster = Cluster::new(&["acme"], 16);
    let mut owners: Vec<_> = (1..=3)
        .map(|key| {
            let mut stream = cluster.stream("acme", key);
            let (epoch, _) = stream.take().unwrap();
            (stream, epoch)
        })
        .collect();
    let change = |epoch, operation| Append {
        epoch,
        expected: 0,
        operation,
        request: b"r",
        events: &[],
        receipt: b"ok",
        outbox: &[],
    };
    for ((stream, epoch), operation) in owners.iter_mut().zip(["yes", "no"]) {
        stream.prepare(&change(*epoch, operation), b"home").unwrap();
    }
    for id in [1, 2, 3] {
        reserve(&mut cluster, id, TOO_MUCH);
    }
    let (last, epoch) = &mut owners[2];
    let refused = eventually("a refusal", || {
        last.prepare(&change(*epoch, "late"), b"").err()
    });
    assert!(matches!(refused, Error::Full(_)), "{refused:?}");
    let id = |operation| TransactionId::new(operation, b"r");
    let (yes, epoch) = &mut owners[0];
    yes.commit_prepared(*epoch, &id("yes")).unwrap();
    assert_eq!(yes.in_doubt().unwrap(), None);
    let (no, epoch) = &mut owners[1];
    no.cancel(*epoch, &id("no"), b"no").unwrap();
    assert_eq!(no.in_doubt().unwrap(), None);
    // A home can still say no, and that holds.
    let (home, epoch) = &mut owners[2];
    home.cancel(*epoch, &id("late"), b"no").unwrap();
    let (decision, _) = home.decision(&id("late")).unwrap().unwrap();
    assert_eq!(decision, Decision::Cancelled);
}
