//! Nodes of an older version in the same group. `ATTO_OLD_NODE` is the program
//! `atto-eventlog-net` at commit 36d425a, the last one that cannot read a change
//! of members. Run with `--ignored`.
mod support;

use atto_eventlog::{Appended, Part, Snapshot};
use atto_eventlog_net::Error;
use support::*;

/// Not a test by itself: the others run this binary again as a node.
#[test]
fn node_process() {
    support::node_process();
}

fn old() -> String {
    std::env::var("ATTO_OLD_NODE").expect("ATTO_OLD_NODE is the program of the older version")
}

/// Five nodes, and number 5 runs the older version and does not lead.
fn mixed() -> Cluster {
    let mut cluster = Cluster::new(&["acme"], 1000);
    cluster.leader(&[1, 2, 3, 4, 5]);
    cluster.kill(5);
    cluster.leader(&[1, 2, 3, 4]);
    cluster.start_old(5, &old());
    cluster
}

#[test]
#[ignore = "needs ATTO_OLD_NODE"]
fn a_command_that_one_node_cannot_read_never_gets_into_the_log() {
    let mut cluster = mixed();
    let mut owner = cluster.stream("acme", 1);
    let (epoch, _) = owner.take().unwrap();
    add(&mut owner, epoch, 0, "one").unwrap();
    cluster.reaches(5, owner.client.seen());

    let new = cluster.create(&[1, 2, 3, 4, 5]);
    let refused = cluster.admin().change(Some(&new), None);
    assert!(
        matches!(&refused, Err(Error::Outdated(nodes)) if *nodes == [5]),
        "{refused:?}"
    );
    // It could read this one, but it cannot say so.
    let snapshot = |sequence| Snapshot {
        sequence,
        epoch,
        schema: 1,
        state: b"one".to_vec(),
    };
    let refused = owner.save_snapshot(&snapshot(1));
    assert!(matches!(refused, Err(Error::Outdated(nodes)) if nodes == [5]));
    let id = stream("acme", 1);
    let both = |expected| {
        [Part {
            stream: &id,
            epoch,
            expected,
            events: &[],
            receipt: b"no",
            outbox: &[],
        }]
    };
    let refused = owner.client.append_all("all", b"all", &both(1));
    assert!(matches!(refused, Err(Error::Outdated(nodes)) if nodes == [5]));
    // What it knows goes on, and it is still there.
    add(&mut owner, epoch, 1, "two").unwrap();
    cluster.reaches(5, owner.client.seen());
    assert!(cluster.running(5));

    cluster.update(5);
    owner.client.patience = std::time::Duration::from_secs(20);
    eventually("the snapshot", || owner.save_snapshot(&snapshot(2)).ok());
    owner.client.append_all("all", b"all", &both(2)).unwrap();
    cluster.admin().change(Some(&new), None).unwrap();
    cluster.becomes(&[1, 2, 3, 4, 5, 6]);
    cluster.reaches(6, owner.client.seen());
}

#[test]
#[ignore = "needs ATTO_OLD_NODE"]
fn several_commands_at_once_go_one_by_one_to_an_older_leader() {
    let mut cluster = Cluster::new(&["acme"], 1000);
    let mut owner = cluster.stream("acme", 1);
    let (epoch, _) = owner.take().unwrap();
    for id in 1..=5 {
        cluster.kill(id);
        cluster.start_old(id, &old());
    }
    // Enough for an older node to refuse the length, and few enough to refuse the kind.
    for (head, count) in [(0, 60), (60, 3)] {
        for (at, one) in add_each(&mut owner, epoch, head, count).iter().enumerate() {
            let head = head + at as i64 + 1;
            assert!(
                matches!(one, Ok(Appended::Committed(r)) if r.head == head),
                "{head}: {one:?}"
            );
        }
    }
    assert_eq!(payloads(&mut owner).len(), 63);
}

#[test]
#[ignore = "needs ATTO_OLD_NODE"]
fn a_node_that_reads_a_command_it_does_not_know_goes_on_after_an_update() {
    let mut cluster = mixed();
    let mut owner = cluster.stream("acme", 1);
    let (epoch, _) = owner.take().unwrap();
    let new = cluster.create(&[1, 2, 3, 4, 5]);
    // The operator insists, although the node is there.
    let mut admin = cluster.admin();
    admin.change_despite(Some(&new), None, &[5]).unwrap();
    eventually("node 5 stops", || (!cluster.running(5)).then_some(()));
    let log = cluster.log(5);
    assert!(log.contains("UnknownCommand"), "{log}");
    add(&mut owner, epoch, 0, "one").unwrap();
    cluster.update(5);
    cluster.becomes(&[1, 2, 3, 4, 5, 6]);
    cluster.reaches(5, owner.client.seen());
}

#[test]
#[ignore = "needs ATTO_OLD_NODE"]
fn a_group_is_updated_one_node_at_a_time_while_an_owner_writes() {
    let mut cluster = Cluster::new(&["acme"], 16);
    for id in 1..=5 {
        cluster.kill(id);
    }
    for id in 1..=5 {
        cluster.start_old(id, &old());
    }
    let mut owner = cluster.stream("acme", 1);
    let (epoch, _) = owner.take().unwrap();
    let mut head = 0;
    let mut write = |owner: &mut atto_eventlog_net::Stream| {
        for _ in 0..10 {
            add(owner, epoch, head, &format!("{head}")).unwrap();
            head += 1;
        }
    };
    write(&mut owner);
    for id in 1..=5 {
        write(&mut owner);
        cluster.update(id);
        cluster.reaches(id, owner.client.seen());
    }
    let new = cluster.create(&[1, 2, 3, 4, 5]);
    cluster.admin().change(Some(&new), None).unwrap();
    cluster.becomes(&[1, 2, 3, 4, 5, 6]);
    for id in 1..=6 {
        cluster.reaches(id, owner.client.seen());
        let client = cluster.client_of("acme", id);
        let mut one = atto_eventlog_net::Stream::new(client, stream("acme", 1));
        let expected: Vec<String> = (0..60).map(|n| n.to_string()).collect();
        assert_eq!(payloads(&mut one), expected, "node {id}");
    }
}
