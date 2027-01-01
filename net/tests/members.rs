//! Nodes are added, removed and replaced while the group works.
mod support;

use atto_eventlog::{command, Error as JournalError};
use atto_eventlog_net::{Client, Error, Stream};
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use support::*;

/// Not a test by itself: the others run this binary again as a node.
#[test]
fn node_process() {
    support::node_process();
}

const ALL: [u64; 5] = [1, 2, 3, 4, 5];

#[test]
fn a_lost_node_is_replaced_and_the_new_one_counts() {
    let mut cluster = Cluster::new(&["acme"], 8);
    let mut owner = cluster.stream("acme", 1);
    let (epoch, _) = owner.take().unwrap();
    // Enough that the new node needs more than the Raft log still holds.
    for n in 0..40 {
        add(&mut owner, epoch, n, &format!("{n}")).unwrap();
    }
    cluster.kill(3);
    std::fs::remove_dir_all(cluster.dir(3)).unwrap();
    let new = cluster.create(&[1, 2, 4, 5]);
    cluster.admin().change(Some(&new), Some(3)).unwrap();
    cluster.becomes(&[1, 2, 4, 5, 6]);
    // With two more gone, nothing is saved without the new node.
    cluster.kill(1);
    cluster.kill(2);
    add(&mut owner, epoch, 40, "40").unwrap();
    cluster.reaches(6, owner.client.seen());
    let mut one = Stream::new(cluster.client_of("acme", 6), stream("acme", 1));
    let expected: Vec<String> = (0..=40).map(|n| n.to_string()).collect();
    assert_eq!(payloads(&mut one), expected);
}

#[test]
fn every_node_is_replaced_while_an_owner_works() {
    let mut cluster = Cluster::new(&["acme"], 16);
    let mut owner = cluster.stream("acme", 1);
    // It is never told about the new nodes.
    owner.client.follow = Some(Duration::from_millis(200));
    let (epoch, _) = owner.take().unwrap();
    let stop = AtomicBool::new(false);
    let (head, mut owner) = std::thread::scope(|scope| {
        let work = scope.spawn(|| {
            let mut head = 0;
            while !stop.load(Ordering::Acquire) {
                let done = add(&mut owner, epoch, head, &format!("{head}")).unwrap();
                head = done.receipt().head;
            }
            (head, owner)
        });
        let end = Stop(&stop);
        let mut group: BTreeSet<u64> = ALL.into();
        for old in ALL {
            let peers: Vec<u64> = group.iter().copied().collect();
            let new = cluster.create(&peers);
            cluster.admin().change(Some(&new), Some(old)).unwrap();
            group.remove(&old);
            group.insert(new.id);
            cluster.becomes(&group.iter().copied().collect::<Vec<_>>());
            cluster.kill(old);
        }
        // One more look, now that only the new ones are left.
        std::thread::sleep(Duration::from_millis(500));
        drop(end);
        work.join().unwrap()
    });
    add(&mut owner, epoch, head, "last").unwrap();
    for id in 6..=10 {
        cluster.reaches(id, owner.client.seen());
        let mut one = Stream::new(cluster.client_of("acme", id), stream("acme", 1));
        assert_eq!(payloads(&mut one).len() as i64, head + 1, "node {id}");
    }
}

#[test]
fn a_group_that_lost_two_nodes_can_still_be_repaired() {
    let mut cluster = Cluster::new(&["acme"], 1000);
    let mut owner = cluster.stream("acme", 1);
    let (epoch, _) = owner.take().unwrap();
    add(&mut owner, epoch, 0, "before").unwrap();
    // One does not answer, and one is not there.
    cluster.signal(4, "STOP");
    cluster.kill(5);
    let new = cluster.create(&[1, 2, 3]);
    let mut admin = cluster.admin();
    // Node 4 might only be away, with a version that cannot read the change.
    let refused = admin.change(Some(&new), Some(5));
    assert!(matches!(refused, Err(Error::Outdated(nodes)) if nodes == [4]));
    assert_eq!(admin.group().unwrap().wanted, ALL);
    cluster.kill(4);
    admin.change_despite(Some(&new), Some(5), &[4]).unwrap();
    cluster.becomes(&[1, 2, 3, 4, 6]);
    // From here on, the group has used the command and nobody is asked.
    let new = cluster.create(&[1, 2, 3, 6]);
    cluster.admin().change(Some(&new), Some(4)).unwrap();
    cluster.becomes(&[1, 2, 3, 6, 7]);
    add(&mut owner, epoch, 1, "after").unwrap();
    cluster.reaches(7, owner.client.seen());
}

#[test]
fn the_logs_say_why_nodes_do_not_talk() {
    let mut cluster = Cluster::new(&["acme"], 1000);
    cluster.leader(&ALL);
    cluster.kill(5);
    // Nobody was told about this one.
    cluster.create(&[1, 2, 3, 4]);
    for id in [1, 2, 3, 4] {
        let refused = "refused a node at 127.0.0.1: its certificate is not listed here";
        for line in [refused, "cannot connect to node 5: "] {
            eventually(line, || cluster.log(id).contains(line).then_some(()));
        }
    }
    let plain = cluster.members[0].address.clone();
    assert!(refuses_plain_text(&plain));
    let line = "refused a client at 127.0.0.1: ";
    eventually(line, || cluster.log(1).contains(line).then_some(()));
    // Node 6 tries again and again, but the log stays short.
    std::thread::sleep(Duration::from_secs(11));
    let count = cluster.log(1).matches("refused a node").count();
    assert_eq!(count, 1, "{}", cluster.log(1));
}

#[test]
fn a_client_finds_a_leader_that_it_has_never_heard_of() {
    let mut cluster = Cluster::new(&["acme"], 1000);
    for old in [1, 2] {
        let new = cluster.create(&[3, 4, 5]);
        cluster.admin().change(Some(&new), Some(old)).unwrap();
    }
    for old in [3, 4] {
        cluster.admin().change(None, Some(old)).unwrap();
    }
    cluster.becomes(&[5, 6, 7]);
    // Make sure that the one node it knows does not lead.
    if cluster.leader(&[5, 6, 7]) == 5 {
        cluster.signal(5, "STOP");
        cluster.leader(&[6, 7]);
        cluster.signal(5, "CONT");
    }
    let known = cluster.members[4].clone();
    let client = Client::new(vec![known], cluster.identity("acme"));
    let mut owner = Stream::new(client, stream("acme", 1));
    owner.client.patience = Duration::from_secs(10);
    let (epoch, _) = owner.take().unwrap();
    add(&mut owner, epoch, 0, "found").unwrap();
}

#[test]
fn a_change_goes_on_without_the_leader_that_began_it() {
    let mut cluster = Cluster::new(&["acme"], 1000);
    let old = cluster.leader(&ALL);
    let rest: Vec<u64> = ALL.into_iter().filter(|id| *id != old).collect();
    // The leader goes away for good, and it is the one that takes the command.
    let new = cluster.create(&rest);
    cluster.admin().change(Some(&new), Some(old)).unwrap();
    cluster.kill(old);
    let mut group = rest.clone();
    group.push(new.id);
    cluster.becomes(&group);

    // It comes back and knows nothing of this. Nobody listens to it any more.
    let leader = cluster.leader(&group);
    cluster.start(old);
    std::thread::sleep(Duration::from_secs(4));
    assert_eq!(cluster.leader(&group), leader);
    let mut lost = Stream::new(cluster.client_of("acme", old), stream("acme", 1));
    lost.client.patience = Duration::from_secs(2);
    assert!(matches!(
        lost.take(),
        Err(Error::Unknown | Error::Unavailable)
    ));
}

#[test]
fn only_an_administrator_changes_the_group_and_only_safely() {
    let mut cluster = Cluster::new(&["acme"], 1000);
    let new = cluster.create(&ALL);
    let mut admin = cluster.admin();
    let mut tenant = cluster.client("acme");
    let command = command::change_members(Some(&new), None).unwrap();
    assert!(matches!(tenant.submit(&command), Err(Error::Forbidden)));
    assert!(matches!(
        tenant.change(Some(&new), None),
        Err(Error::Forbidden)
    ));
    assert_eq!(tenant.group().unwrap().voters, ALL);
    let acquire = command::acquire(&stream("acme", 1), 0);
    assert!(matches!(admin.submit(&acquire), Err(Error::Forbidden)));

    // Two nodes with one certificate could not be told apart.
    let mut copy = new.clone();
    for cert in [&cluster.certificates[1], &cluster.identity("acme").cert] {
        copy.cert = cert.clone();
        let refused = admin.change(Some(&copy), None);
        assert!(matches!(
            refused,
            Err(Error::Refused(JournalError::Members))
        ));
    }
    admin.change(Some(&new), Some(2)).unwrap();
    admin.change(Some(&new), Some(2)).unwrap();
    cluster.becomes(&[1, 3, 4, 5, 6]);
    let mut back = new.clone();
    (back.id, back.cert) = (2, cluster.certificates[1].clone());
    let refused = admin.change(Some(&back), None);
    assert!(matches!(
        refused,
        Err(Error::Refused(JournalError::Members))
    ));
    for id in [1, 3] {
        admin.change(None, Some(id)).unwrap();
    }
    cluster.becomes(&[4, 5, 6]);
    let refused = admin.change(None, Some(4));
    assert!(matches!(
        refused,
        Err(Error::Refused(JournalError::Members))
    ));
    for id in [1, 2, 3] {
        cluster.kill(id);
    }
    let mut owner = cluster.stream("acme", 1);
    let (epoch, _) = owner.take().unwrap();
    add(&mut owner, epoch, 0, "three are enough").unwrap();
}

#[test]
fn an_operator_replaces_a_node_from_the_command_line() {
    let mut cluster = Cluster::new(&["acme"], 1000);
    let new = cluster.create(&ALL);
    cluster.becomes(&ALL);
    let dir = cluster.operator();
    let words = |text: &str| -> Vec<String> { text.split(' ').map(String::from).collect() };
    assert!(atto_eventlog_net::show(&dir)
        .unwrap()
        .contains("complete\nvoters [1, 2, 3, 4, 5]"));
    let cert = cluster.dir(6).join("cert.der");
    let text = format!(
        "add 6 {} {} {} remove 1",
        new.peers,
        new.clients,
        cert.display()
    );
    let shown = atto_eventlog_net::change(&dir, &words(&text)).unwrap();
    assert!(
        shown.starts_with("complete\nvoters [2, 3, 4, 5, 6]"),
        "{shown}"
    );
    assert!(
        shown.contains(&format!("added 6 peers {}", new.peers)),
        "{shown}"
    );
    for bad in ["", "add 7", "remove x", "remove 1 2"] {
        assert!(
            atto_eventlog_net::change(&dir, &words(bad)).is_err(),
            "{bad}"
        );
    }
    let refused = atto_eventlog_net::change(&dir, &words("remove 9")).unwrap_err();
    assert_eq!(refused, "the group cannot change like that");
}
