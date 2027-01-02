//! Certificates of clients and nodes come and go while the nodes run.
mod support;

use atto_eventlog::{command, Error as JournalError};
use atto_eventlog_net::{reload, Client, Error, Identity, Stream};
use std::fs;
use std::io::{Read, Write};
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::Duration;
use support::*;

const ALL: [u64; 5] = [1, 2, 3, 4, 5];

/// Not a test by itself: the others run this binary again as a node.
#[test]
fn node_process() {
    support::node_process();
}

fn conf(cluster: &Cluster, id: u64) -> String {
    fs::read_to_string(cluster.dir(id).join("node.conf")).unwrap()
}

/// Change the configuration of one node, which does not know it yet.
fn edit(cluster: &Cluster, id: u64, from: &str, to: &str) {
    let text = conf(cluster, id);
    assert!(text.contains(from), "{from} is not in {text}");
    fs::write(cluster.dir(id).join("node.conf"), text.replace(from, to)).unwrap();
}

/// List a certificate on every node, as `line` says, and let them read it.
fn list(cluster: &Cluster, file: &str, identity: &Identity, line: &str) {
    for id in ALL {
        fs::write(cluster.dir(id).join(file), &identity.cert).unwrap();
        edit(cluster, id, "lease ", &format!("{line}\nlease "));
        let done = reload(&cluster.dir(id)).unwrap();
        assert!(done.contains("added 1, withdrawn 0"), "{done}");
    }
}

fn withdraw(cluster: &Cluster, line: &str) {
    for id in ALL {
        edit(cluster, id, &format!("{line}\n"), "");
        let done = reload(&cluster.dir(id)).unwrap();
        assert!(done.contains("added 0, withdrawn 1"), "{done}");
    }
}

fn with(cluster: &Cluster, identity: &Identity) -> Client {
    let mut client = Client::new(cluster.members.clone(), identity.clone());
    client.patience = Duration::from_secs(5);
    client
}

#[test]
fn a_certificate_is_replaced_while_its_tenant_writes() {
    let mut cluster = Cluster::new(&["acme"], 1000);
    let mut owner = cluster.stream("acme", 1);
    let (epoch, _) = owner.take().unwrap();
    // It has an open connection to every node.
    let mut open: Vec<Client> = ALL.map(|id| cluster.client_of("acme", id)).into();
    for client in &mut open {
        assert!(client.status().is_some());
        client.patience = Duration::from_millis(500);
    }

    let fresh = cluster.authority.issue("acme");
    let stop = AtomicBool::new(false);
    thread::scope(|scope| {
        let _stop = Stop(&stop);
        let owner = &mut owner;
        let writer = scope.spawn(|| {
            let mut head = 0;
            while !stop.load(Ordering::Acquire) {
                match add(owner, epoch, head, &format!("op{head}")) {
                    Ok(done) => head = done.receipt().head,
                    Err(error) => return (head, Some(error)),
                }
            }
            (head, None)
        });
        list(&cluster, "fresh.der", &fresh, "tenant acme fresh.der");
        // Both are good now. Nothing of this stops the one that writes.
        let mut next = Stream::new(with(&cluster, &fresh), stream("acme", 1));
        let before = payloads(&mut next).len();
        eventually("more", || {
            (payloads(&mut next).len() > before).then_some(())
        });
        assert!(!writer.is_finished());

        withdraw(&cluster, "tenant acme acme.der");
        let (head, error) = writer.join().unwrap();
        assert!(matches!(error, Some(Error::Forbidden)), "{error:?}");
        // What it was told is there, and nothing comes after this.
        let after = payloads(&mut next).len() as i64;
        assert!((head..=head + 1).contains(&after), "{head} {after}");
        for client in &mut open {
            let taken = client.submit(&command::acquire(&stream("acme", 1), epoch));
            assert!(
                matches!(taken, Err(Error::Forbidden | Error::Unavailable)),
                "{taken:?}"
            );
        }
        let (newer, kept) = next.take().unwrap();
        assert!(newer > epoch && kept == after);
        add(&mut next, newer, kept, "fresh").unwrap();
    });
    // No node was restarted for it, and a restart does not bring it back.
    assert!(ALL.into_iter().all(|id| cluster.running(id)));
    cluster.kill(1);
    cluster.start(1);
    cluster.reaches_as(&fresh, 1, 1);
    let mut old = cluster.client_of("acme", 1);
    assert!(old.status().is_none());
}

#[test]
fn a_tenant_and_an_administrator_come_and_go() {
    let cluster = Cluster::new(&["acme"], 1000);
    let other = cluster.authority.issue("other");
    let mut theirs = Stream::new(with(&cluster, &other), stream("other", 1));
    theirs.client.patience = Duration::from_millis(500);
    assert!(theirs.take().is_err());
    list(&cluster, "other.der", &other, "tenant other other.der");
    theirs.client.patience = Duration::from_secs(20);
    let (epoch, _) = theirs.take().unwrap();
    add(&mut theirs, epoch, 0, "one").unwrap();
    // It has its own streams, and only those.
    let mut foreign = Stream::new(with(&cluster, &other), stream("acme", 1));
    assert!(matches!(foreign.take(), Err(Error::Forbidden)));

    // The same certificate for another tenant is another client.
    for id in ALL {
        edit(&cluster, id, "tenant other ", "tenant third ");
        let done = reload(&cluster.dir(id)).unwrap();
        assert!(done.contains("added 1, withdrawn 1"), "{done}");
    }
    let refused = add(&mut theirs, epoch, 1, "two");
    assert!(matches!(refused, Err(Error::Forbidden)), "{refused:?}");

    let second = cluster.authority.issue("admin");
    list(&cluster, "second.der", &second, "admin second.der");
    let (mut first, mut second) = (cluster.admin(), with(&cluster, &second));
    first.patience = Duration::from_secs(1);
    assert_eq!(first.group().unwrap().voters, ALL);
    withdraw(&cluster, "admin admin.der");
    let refused = first.change(None, Some(5));
    assert!(
        matches!(refused, Err(Error::Forbidden | Error::Unavailable)),
        "{refused:?}"
    );
    assert_eq!(second.group().unwrap().wanted, ALL);
    second.change(None, Some(5)).unwrap();
}

#[test]
fn a_bad_list_changes_nothing() {
    let cluster = Cluster::new(&["acme"], 1000);
    let mut owner = cluster.stream("acme", 1);
    let (epoch, _) = owner.take().unwrap();
    let good = conf(&cluster, 1);
    let more = cluster.authority.issue("more");
    fs::write(cluster.dir(1).join("more.der"), &more.cert).unwrap();
    let with_more = |from: &str, to: &str| {
        let text = format!("{good}tenant more more.der\n");
        assert!(text.contains(from));
        text.replace(from, to)
    };
    for (text, why) in [
        (with_more("more.der", "none.der"), "none.der"),
        (with_more("tenant more", "tenant"), "cannot read"),
        (with_more("lease 300", "lease 400"), "Also changed: lease"),
        (with_more("keep 1000", "keep 999"), "Also changed: keep"),
        (with_more("group accounts", "group other"), "changed: group"),
        (with_more("more.der", "node-2.der"), "certificate of a node"),
        (with_more("more.der", "cert.der"), "certificate of a node"),
        (with_more("more.der", "acme.der"), "ambiguous"),
        (
            good.replace("tenant acme acme.der\n", "")
                .replace("admin admin.der\n", ""),
            "needs a tenant or an admin",
        ),
    ] {
        fs::write(cluster.dir(1).join("node.conf"), text).unwrap();
        let refused = reload(&cluster.dir(1)).unwrap_err();
        assert!(refused.contains(why), "{refused}, not {why}");
    }
    // The old list still holds on that node, for old and new connections.
    for _ in 0..2 {
        assert!(cluster.client_of("acme", 1).status().is_some());
    }
    let mut unlisted = with(&cluster, &more);
    unlisted.patience = Duration::from_millis(500);
    assert!(unlisted.status().is_none());
    add(&mut owner, epoch, 0, "one").unwrap();
    // Nothing is left of it, and a good list works after all.
    fs::write(cluster.dir(1).join("node.conf"), &good).unwrap();
    let same = reload(&cluster.dir(1)).unwrap();
    assert!(same.contains("clients 2, added 0, withdrawn 0"), "{same}");
    assert!(!cluster.dir(1).join("reload").exists());
    assert!(!cluster.dir(1).join("reload.answer").exists());
    let late = owner.append(&atto_eventlog::Append {
        epoch: epoch - 1,
        expected: 1,
        operation: "late",
        request: b"",
        events: &[],
        receipt: b"",
        outbox: &[],
    });
    assert!(matches!(
        late,
        Err(Error::Refused(JournalError::StaleEpoch { .. }))
    ));
}

#[test]
fn a_node_that_is_not_there_is_reported() {
    let mut cluster = Cluster::new(&["acme"], 1000);
    cluster.kill(2);
    let silent = reload(&cluster.dir(2)).unwrap_err();
    assert!(silent.contains("does not answer"), "{silent}");
    assert!(!cluster.dir(2).join("reload").exists());
}

fn connect(cluster: &Cluster, to: u64, identity: &Identity) -> Option<impl Read + Write> {
    let address = cluster.peer_addresses[to as usize - 1].parse().unwrap();
    let Identity { ca, cert, key } = identity.clone();
    atto_transport::connect(address, format!("node-{to}"), ca, cert, key).ok()
}

/// Whether node `to` still answers on this connection, which copies history.
fn answers(io: &mut (impl Read + Write)) -> bool {
    let range = [0u64.to_be_bytes(), 1u64.to_be_bytes()].concat();
    let sent = io.write_all(&range).and_then(|()| io.flush());
    let (mut size, mut page) = ([0; 4], vec![]);
    let read = sent.and_then(|()| io.read_exact(&mut size)).and_then(|()| {
        page.resize(u32::from_be_bytes(size) as usize, 0);
        io.read_exact(&mut page)
    });
    read.is_ok()
}

fn accepts(cluster: &Cluster, to: u64, identity: &Identity) -> bool {
    connect(cluster, to, identity)
        .is_some_and(|mut io| io.write_all(b"H").is_ok() && answers(&mut io))
}

fn identity_of(cluster: &Cluster, id: u64) -> Identity {
    let file = |name| fs::read(cluster.dir(id).join(name)).unwrap();
    Identity {
        ca: file("ca.der"),
        cert: file("cert.der"),
        key: file("key.der"),
    }
}

fn take_identity(cluster: &Cluster, id: u64, identity: &Identity) {
    fs::write(cluster.dir(id).join("cert.der"), &identity.cert).unwrap();
    fs::write(cluster.dir(id).join("key.der"), &identity.key).unwrap();
}

/// Change the certificates of node `id` in the files of all others.
fn tell_others(cluster: &Cluster, id: u64, from: &str, to: &str) {
    for other in ALL.into_iter().filter(|other| *other != id) {
        edit(cluster, other, from, to);
        let done = reload(&cluster.dir(other)).unwrap();
        let changed = format!("peers that changed: {id}\n");
        assert!(done.contains(&changed), "{done}");
        assert!(done.contains("added 0, withdrawn 0"), "{done}");
    }
}

#[test]
fn every_node_gets_a_new_certificate_while_a_tenant_writes() {
    let mut cluster = Cluster::new(&["acme"], 1000);
    let mut owner = cluster.stream("acme", 1);
    let (epoch, _) = owner.take().unwrap();
    add(&mut owner, epoch, 0, "op0").unwrap();
    // `answers` asks for this command, and a node without it closes the connection.
    for id in ALL {
        cluster.reaches(id, 1);
    }
    let stop = AtomicBool::new(false);
    let mut old = vec![];
    let head = thread::scope(|scope| {
        let _stop = Stop(&stop);
        let owner = &mut owner;
        let writer = scope.spawn(|| {
            let mut head = 1;
            while !stop.load(Ordering::Acquire) {
                let done = add(owner, epoch, head, &format!("op{head}")).unwrap();
                head = done.receipt().head;
            }
            head
        });
        for id in ALL {
            let (before, fresh) = (
                identity_of(&cluster, id),
                cluster.authority.issue(&format!("node-{id}")),
            );
            let (file, new) = (format!("node-{id}.der"), format!("fresh-{id}.der"));
            for other in ALL {
                fs::write(cluster.dir(other).join(&new), &fresh.cert).unwrap();
            }
            let next = id % 5 + 1;
            let mut open = connect(&cluster, next, &before).unwrap();
            open.write_all(b"H").unwrap();
            assert!(answers(&mut open));
            assert!(!accepts(&cluster, next, &fresh));

            tell_others(&cluster, id, &file, &format!("{file} {new}"));
            assert!(accepts(&cluster, next, &fresh) && answers(&mut open));
            take_identity(&cluster, id, &fresh);
            let done = reload(&cluster.dir(id)).unwrap();
            assert!(done.contains("this node has a new certificate"), "{done}");
            tell_others(&cluster, id, &format!("{file} {new}"), &new);

            // The old one is worth nothing now, also on a connection from before.
            assert!(!answers(&mut open));
            assert!(!accepts(&cluster, next, &before) && accepts(&cluster, next, &fresh));
            old.push(before);
        }
        stop.store(true, Ordering::Release);
        writer.join().unwrap()
    });
    assert!(ALL.into_iter().all(|id| cluster.running(id)));
    assert_eq!(payloads(&mut owner).len() as i64, head);
    // Each node gets everything over the new connections, and a restart changes nothing.
    for id in ALL {
        cluster.reaches(id, head as u64);
    }
    for id in [1, 2] {
        cluster.kill(id);
    }
    add(&mut owner, epoch, head, "three nodes").unwrap();
    for id in [1, 2] {
        cluster.start(id);
        cluster.reaches(id, head as u64 + 1);
        assert!(!accepts(&cluster, id, &old[2]));
    }
}

#[test]
fn a_certificate_that_would_cut_a_node_off_is_refused() {
    let cluster = Cluster::new(&["acme"], 1000);
    let mut owner = cluster.stream("acme", 1);
    let (epoch, _) = owner.take().unwrap();
    let good = identity_of(&cluster, 1);
    let fresh = cluster.authority.issue("node-1");
    let refused = |identity: &Identity, why: &str| {
        take_identity(&cluster, 1, identity);
        let refused = reload(&cluster.dir(1)).unwrap_err();
        assert!(refused.contains(why), "{refused}, not {why}");
    };
    // No other node lists it yet.
    refused(&fresh, "does not accept the new certificate");
    // It is not for this key, not for this node, or from someone else.
    let mut wrong = fresh.clone();
    wrong.key = good.key.clone();
    refused(&wrong, "cert.der");
    refused(&cluster.authority.issue("node-2"), "cert.der");
    refused(&Authority::new().issue("node-1"), "cert.der");
    take_identity(&cluster, 1, &good);

    // Three of four list it. The fourth one would be lost.
    for other in [2, 3, 4] {
        fs::write(cluster.dir(other).join("fresh.der"), &fresh.cert).unwrap();
        edit(&cluster, other, "node-1.der", "node-1.der fresh.der");
        reload(&cluster.dir(other)).unwrap();
    }
    refused(&fresh, "node 5 does not accept the new certificate");
    take_identity(&cluster, 1, &good);

    let same = reload(&cluster.dir(1)).unwrap();
    assert_eq!(same, "clients 2, added 0, withdrawn 0\n");
    add(&mut owner, epoch, 0, "one").unwrap();
    ALL.into_iter().for_each(|id| cluster.reaches(id, 1));
}

#[test]
fn an_added_node_gets_a_new_certificate() {
    let mut cluster = Cluster::new(&["acme"], 1000);
    let mut owner = cluster.stream("acme", 1);
    let (epoch, _) = owner.take().unwrap();
    let six = cluster.create(&[1, 2, 4, 5]);
    let address = six.peers.clone();
    cluster.admin().change(Some(&six), Some(3)).unwrap();
    cluster.becomes(&[1, 2, 4, 5, 6]);

    // A member of the group cannot be left out.
    let whole = conf(&cluster, 6);
    let without: Vec<&str> = whole.lines().filter(|l| !l.starts_with("peer 4")).collect();
    fs::write(cluster.dir(6).join("node.conf"), without.join("\n")).unwrap();
    let missing = reload(&cluster.dir(6)).unwrap_err();
    assert!(missing.contains("node 4 is in the group"), "{missing}");
    fs::write(cluster.dir(6).join("node.conf"), whole).unwrap();

    // The others know it from the journal. A line in their files comes first.
    let (old, fresh) = (identity_of(&cluster, 6), cluster.authority.issue("node-6"));
    let tell = |from: &str, to: &str| {
        for other in [1, 2, 4, 5] {
            fs::write(cluster.dir(other).join("old.der"), &old.cert).unwrap();
            fs::write(cluster.dir(other).join("fresh.der"), &fresh.cert).unwrap();
            edit(&cluster, other, from, to);
            let done = reload(&cluster.dir(other)).unwrap();
            assert!(done.contains("peers that changed: 6\n"), "{done}");
        }
    };
    let both = format!("peer 6 {address} old.der fresh.der\nlease ");
    tell("lease ", &both);
    take_identity(&cluster, 6, &fresh);
    let done = reload(&cluster.dir(6)).unwrap();
    assert!(done.contains("this node has a new certificate"), "{done}");
    tell("old.der fresh.der", "fresh.der");
    assert!(!accepts(&cluster, 1, &old) && accepts(&cluster, 1, &fresh));

    // Three of five are enough, and this one is needed for it.
    cluster.kill(1);
    cluster.kill(2);
    add(&mut owner, epoch, 0, "one").unwrap();
    cluster.reaches(6, 1);
}
