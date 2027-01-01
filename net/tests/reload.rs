//! Certificates of clients come and go while the nodes run.
mod support;

use atto_eventlog::{command, Error as JournalError};
use atto_eventlog_net::{reload, Client, Error, Identity, Stream};
use std::fs;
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
