//! One failure per test, on five processes with real files and connections.
mod support;

use atto_eventlog::{command, Appended, Error as JournalError, Snapshot};
use atto_eventlog_net::wire::{read_frame, write_frame, Request, Response};
use atto_eventlog_net::{Error, Stream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use support::*;

/// Not a test by itself: the others run this binary again as a node.
#[test]
fn node_process() {
    support::node_process();
}

const ALL: [u64; 5] = [1, 2, 3, 4, 5];

fn others(id: u64) -> Vec<u64> {
    ALL.into_iter().filter(|other| *other != id).collect()
}

#[test]
fn a_killed_leader_loses_nothing_that_was_acknowledged() {
    let mut cluster = Cluster::new(&["acme"], 16);
    let mut owner = cluster.stream("acme", 1);
    let (epoch, mut head) = owner.take().unwrap();
    let mut expected = vec![];
    for round in 0..4 {
        for n in 0..10 {
            let operation = format!("{round}-{n}");
            let done = add(&mut owner, epoch, head, &operation).unwrap();
            assert!(matches!(done, Appended::Committed(_)), "{done:?}");
            head = done.receipt().head;
            expected.push(operation);
        }
        let leader = cluster.leader(&ALL);
        cluster.kill(leader);
        // The owner goes on through the other four.
        let operation = format!("{round}-without-{leader}");
        head = add(&mut owner, epoch, head, &operation)
            .unwrap()
            .receipt()
            .head;
        expected.push(operation);
        cluster.start(leader);
    }
    // Each node has all of it, read from that node alone.
    let seen = owner.client.seen();
    for id in ALL {
        cluster.reaches(id, seen);
        let mut one = Stream::new(cluster.client_of("acme", id), stream("acme", 1));
        assert_eq!(payloads(&mut one), expected, "node {id}");
    }
}

#[test]
fn a_leader_that_was_frozen_cannot_commit_or_split_the_history() {
    let cluster = Cluster::new(&["acme"], 1000);
    let mut first = cluster.stream("acme", 1);
    let (epoch, _) = first.take().unwrap();
    add(&mut first, epoch, 0, "before").unwrap();
    let old = cluster.leader(&ALL);
    cluster.signal(old, "STOP");
    let new = cluster.leader(&others(old));
    let mut second = Stream::new(cluster.client_of("acme", new), stream("acme", 1));
    let (later, head) = second.take().unwrap();
    assert!(later > epoch && head == 1);
    add(&mut second, later, 1, "after").unwrap();
    // It wakes up and still believes that it leads.
    cluster.signal(old, "CONT");
    let snapshot = |epoch| Snapshot {
        sequence: 2,
        epoch,
        schema: 1,
        state: b"both".to_vec(),
    };
    let stale = second.save_snapshot(&snapshot(epoch));
    assert!(matches!(
        stale,
        Err(Error::Refused(JournalError::StaleEpoch { .. }))
    ));
    assert_eq!(second.snapshot().unwrap(), None);
    second.save_snapshot(&snapshot(later)).unwrap();
    let mut woken = Stream::new(cluster.client_of("acme", old), stream("acme", 1));
    woken.client.patience = Duration::from_secs(2);
    let late = add(&mut woken, epoch, 1, "late");
    assert!(
        matches!(
            late,
            Err(Error::Unknown
                | Error::Unavailable
                | Error::Refused(JournalError::StaleEpoch { .. }))
        ),
        "{late:?}"
    );
    cluster.reaches(old, second.client.seen());
    let mut all = Stream::new(cluster.client_of("acme", old), stream("acme", 1));
    assert_eq!(payloads(&mut all), ["before", "after"]);
    assert_eq!(all.snapshot().unwrap(), Some(snapshot(later)));
}

#[test]
fn only_the_side_with_a_majority_commits() {
    let cluster = Cluster::new(&["acme"], 1000);
    let mut owner = cluster.stream("acme", 0);
    let (epoch, _) = owner.take().unwrap();
    let old = cluster.leader(&ALL);
    let small = [old, others(old)[0]];
    let large: Vec<u64> = ALL.into_iter().filter(|id| !small.contains(id)).collect();
    let mut cut: Vec<_> = (1..=4)
        .map(|key| {
            let mut one = Stream::new(cluster.client_of("acme", old), stream("acme", key));
            let (epoch, _) = one.take().unwrap();
            one.client.patience = Duration::from_secs(1);
            (one, epoch)
        })
        .collect();
    cluster.split(&small, false);
    let seen = std::thread::scope(|scope| {
        // The old leader puts these in its log, but it cannot commit them.
        for (one, epoch) in &mut cut {
            scope.spawn(|| {
                let lost = add(one, *epoch, 0, "lost");
                assert!(
                    matches!(lost, Err(Error::Unknown | Error::Unavailable)),
                    "{lost:?}"
                );
            });
        }
        // Others take their places while their callers still wait. The answer
        // to one command must never be the outcome of another.
        let new = cluster.leader(&large);
        let mut majority = Stream::new(cluster.client_of("acme", new), stream("acme", 0));
        for n in 0..6 {
            add(&mut majority, epoch, n, &format!("kept{n}")).unwrap();
        }
        cluster.split(&small, true);
        majority.client.seen()
    });
    for id in ALL {
        cluster.reaches(id, seen);
        for key in 0..=4 {
            let mut one = Stream::new(cluster.client_of("acme", id), stream("acme", key));
            let wanted = if key == 0 { 6 } else { 0 };
            assert_eq!(payloads(&mut one).len(), wanted, "node {id} stream {key}");
        }
    }
}

#[test]
fn a_node_that_missed_the_history_copies_and_keeps_it() {
    let mut cluster = Cluster::new(&["acme"], 8);
    let away = others(cluster.leader(&ALL))[0];
    cluster.kill(away);
    // More than two pages of history. Raft's log drops nearly all of it.
    let writing = &cluster;
    let write = |key: i64| {
        let mut owner = writing.stream("acme", key);
        let (epoch, _) = owner.take().unwrap();
        for n in 0..30 {
            add(&mut owner, epoch, n, &format!("{key}-{n}")).unwrap();
        }
        owner.client.seen()
    };
    let seen = std::thread::scope(|scope| {
        let writers: Vec<_> = (0..20).map(|key| scope.spawn(move || write(key))).collect();
        let seen = writers.into_iter().map(|w| w.join().unwrap());
        seen.max().unwrap()
    });
    cluster.start(away);
    cluster.reaches(away, seen);
    assert!(cluster.dir(away).join("history.part").exists());
    // It must hold the history itself now: two others are lost.
    let leader = cluster.leader(&others(away));
    for id in others(away).into_iter().filter(|id| *id != leader).take(2) {
        cluster.kill(id);
    }
    let mut owner = cluster.stream("acme", 7);
    let (epoch, head) = owner.take().unwrap();
    assert_eq!(head, 30);
    add(&mut owner, epoch, head, "last").unwrap();
    cluster.reaches(away, owner.client.seen());
    cluster.kill(away);
    cluster.start(away);
    cluster.reaches(away, owner.client.seen());
    for key in 0..20 {
        let mut one = Stream::new(cluster.client_of("acme", away), stream("acme", key));
        let mut wanted: Vec<String> = (0..30).map(|n| format!("{key}-{n}")).collect();
        wanted.extend((key == 7).then(|| "last".to_string()));
        assert_eq!(payloads(&mut one), wanted);
    }
}

#[test]
fn a_certificate_opens_its_own_tenant_and_nothing_else() {
    let mut cluster = Cluster::new(&["acme", "other"], 1000);
    let mut owner = cluster.stream("acme", 1);
    let (epoch, _) = owner.take().unwrap();
    add(&mut owner, epoch, 0, "private").unwrap();

    // The right name with the wrong certificate.
    let mut thief = Stream::new(cluster.client("other"), stream("acme", 1));
    assert!(matches!(thief.take(), Err(Error::Forbidden)));
    assert!(matches!(thief.read(0, 10), Err(Error::Forbidden)));
    assert!(matches!(thief.pending(epoch, 10), Err(Error::Forbidden)));
    assert!(matches!(thief.renew(epoch), Err(Error::Forbidden)));
    assert!(matches!(thief.release(epoch), Err(Error::Forbidden)));
    assert!(matches!(thief.snapshot(), Err(Error::Forbidden)));
    assert!(matches!(
        add(&mut thief, epoch, 1, "x"),
        Err(Error::Forbidden)
    ));

    // A certificate from the same authority that nobody listed.
    let unlisted = cluster.authority.issue("acme");
    let mut client = atto_eventlog_net::Client::new(cluster.members.clone(), unlisted);
    client.patience = Duration::from_millis(300);
    let answer = client.submit(&command::acquire(&stream("acme", 1), 0));
    assert!(
        matches!(answer, Err(Error::Unavailable | Error::Unknown)),
        "{answer:?}"
    );

    // A listed client cannot use the port for nodes.
    let identity = cluster.identity("acme");
    let connect = |address: &str| {
        let (ca, cert, key) = (
            identity.ca.clone(),
            identity.cert.clone(),
            identity.key.clone(),
        );
        atto_transport::connect(address.parse().unwrap(), "node-1".into(), ca, cert, key)
    };
    if let Ok(mut io) = connect(&cluster.peer_addresses[0]) {
        // With TLS 1.3 the client learns of the refusal on its first read.
        let sent = write_frame(&mut io, b"R");
        assert!(sent.is_err() || read_frame(&mut io, 100).is_err());
    }
    assert!(refuses_plain_text(&cluster.members[0].address));

    // Commands that no replica could read. If one got into the log, every
    // node would stop.
    let good = command::acquire(&stream("acme", 1), epoch);
    let mut unknown = good.clone();
    unknown[1] = 77;
    let mut io = connect(&cluster.members[0].address).unwrap();
    for bad in [
        &good[..good.len() - 1],
        &unknown,
        &[],
        &[&good[..], &[0]].concat(),
    ] {
        write_frame(&mut io, &Request::Submit(bad.to_vec()).encode()).unwrap();
        let answer = Response::decode(&read_frame(&mut io, 100).unwrap()).unwrap();
        assert!(matches!(answer, Response::Forbidden), "{answer:?}");
    }
    add(&mut owner, epoch, 1, "still works").unwrap();
    assert_eq!(payloads(&mut owner), ["private", "still works"]);
    assert!(ALL.into_iter().all(|id| cluster.running(id)));
}

#[test]
fn a_reader_never_goes_back_in_time() {
    let cluster = Cluster::new(&["acme"], 1000);
    let mut owner = cluster.stream("acme", 1);
    let (epoch, _) = owner.take().unwrap();
    let behind = others(cluster.leader(&ALL))[0];
    cluster.reaches(behind, owner.client.seen());
    cluster.split(&[behind], false);
    add(&mut owner, epoch, 0, "new").unwrap();
    // The node cannot know that it is behind, but the reader does.
    let read = |seen: u64| {
        let request = Request::Read {
            seen,
            stream: stream("acme", 1).encode(),
            after: 0,
            limit: 10,
        };
        let identity = cluster.identity("acme");
        let mut io = atto_transport::connect(
            cluster.members[behind as usize - 1]
                .address
                .parse()
                .unwrap(),
            format!("node-{behind}"),
            identity.ca,
            identity.cert,
            identity.key,
        )
        .unwrap();
        write_frame(&mut io, &request.encode()).unwrap();
        Response::decode(&read_frame(&mut io, 1000).unwrap()).unwrap()
    };
    assert!(matches!(read(0), Response::Events(events) if events.is_empty()));
    let seen = owner.client.seen();
    assert!(matches!(read(seen), Response::Behind));
    cluster.split(&[behind], true);
    cluster.reaches(behind, seen);
    assert!(matches!(read(seen), Response::Events(events) if events.len() == 1));
}

#[test]
fn an_owner_that_is_there_keeps_its_stream() {
    let mut cluster = Cluster::with_lease(&["acme"], 1000, 3000);
    let mut owner = cluster.stream("acme", 1);
    let (epoch, mut head) = owner.take().unwrap();
    let stop = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let mut rival = cluster.stream("acme", 1);
        rival.client.patience = Duration::from_millis(200);
        let rival = scope.spawn(|| {
            let (mut rival, mut refused) = (rival, 0);
            while !stop.load(Ordering::Acquire) {
                match rival.take() {
                    Err(Error::Held) => refused += 1,
                    // While there is no leader.
                    Err(Error::Unavailable | Error::Unknown) => {}
                    other => panic!("{other:?}"),
                }
            }
            (rival, refused)
        });
        // For longer than a lease, and across two changes of the leader.
        for round in 0..12 {
            assert_eq!(owner.renew(epoch).unwrap(), Duration::from_secs(3));
            head = add(&mut owner, epoch, head, &format!("{round}"))
                .unwrap()
                .receipt()
                .head;
            if round % 5 == 4 {
                let leader = cluster.leader(&ALL);
                cluster.kill(leader);
                owner.renew(epoch).unwrap();
                cluster.start(leader);
            }
            std::thread::sleep(Duration::from_millis(300));
        }
        stop.store(true, Ordering::Release);
        let (mut rival, refused) = rival.join().unwrap();
        assert!(refused > 5, "{refused}");
        // Once the owner is done, the rival need not wait for the lease.
        owner.release(epoch).unwrap();
        rival.client.patience = Duration::from_secs(1);
        let (later, at) = rival.take().unwrap();
        assert!(later > epoch && at == head);
    });
    let gone = owner.renew(epoch);
    assert!(matches!(
        gone,
        Err(Error::Refused(JournalError::StaleEpoch { .. }))
    ));
}

#[test]
fn a_silent_owner_is_replaced_and_cannot_go_on() {
    let cluster = Cluster::with_lease(&["acme"], 1000, 1500);
    let mut first = cluster.stream("acme", 1);
    let (epoch, _) = first.take().unwrap();
    let start = Instant::now();
    first.renew(epoch).unwrap();
    let mut second = cluster.stream("acme", 1);
    let (later, _) = second.take().unwrap();
    assert!(start.elapsed() >= Duration::from_millis(1500));
    for stale in [
        first.renew(epoch).map(|_| ()),
        first.release(epoch),
        add(&mut first, epoch, 0, "late").map(|_| ()),
    ] {
        assert!(
            matches!(
                stale,
                Err(Error::Refused(JournalError::StaleEpoch { current })) if current == later
            ),
            "{stale:?}"
        );
    }
    // The old owner's release did not end the new one's lease.
    first.client.patience = Duration::from_millis(100);
    assert!(matches!(first.take(), Err(Error::Held)));
    add(&mut second, later, 0, "mine").unwrap();
}

#[test]
fn a_new_leader_does_not_give_streams_away() {
    let lease = Duration::from_secs(4);
    let mut cluster = Cluster::with_lease(&["acme"], 1000, lease.as_millis() as u64);
    let mut owner = cluster.stream("acme", 1);
    let (epoch, _) = owner.take().unwrap();
    // All nodes have now run for longer than a lease.
    std::thread::sleep(lease);
    owner.renew(epoch).unwrap();
    let old = cluster.leader(&ALL);
    cluster.kill(old);
    let new = cluster.leader(&others(old));
    // The owner says nothing, and the new leader has never heard of it.
    let mut rival = Stream::new(cluster.client_of("acme", new), stream("acme", 1));
    rival.client.patience = Duration::from_millis(500);
    let answer = rival.take();
    assert!(matches!(answer, Err(Error::Held)), "{answer:?}");
    owner.renew(epoch).unwrap();
}
