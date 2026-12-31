//! Actors compiled from Atto own their streams on five journal nodes.
mod support;

use atto_eventlog::{Append, Event, Snapshot};
use support::nodes::Cluster;
use support::*;

/// Not a test by itself: the others run this binary again as a node.
#[test]
fn node_process() {
    nodes::node_process();
}

#[test]
fn answers_come_from_saved_events() {
    let cluster = Cluster::new(&[TENANT], 1000);
    let mut owner = Owner::start(&cluster);
    assert_eq!(owner.sorted(2), ["open alice 0", "open bob 0"]);
    assert_eq!(owner.ask("alice a deposit 100"), "alice a accepted:100");
    assert_eq!(owner.ask("alice b withdraw 30"), "alice b accepted:70");
    assert_eq!(owner.ask("alice c withdraw 71"), "alice c refused:70");
    assert_eq!(owner.ask("bob a deposit 5"), "bob a accepted:5");
    // The same command again, then another one under its ID.
    assert_eq!(owner.ask("alice a deposit 100"), "alice a accepted:100");
    assert_eq!(owner.ask("alice a deposit 1"), "alice a conflict");
    assert_eq!(owner.ask("alice d deposit 1"), "alice d accepted:71");
    // Nothing a customer writes can stop the owner.
    let long = format!("alice {} deposit 1", "x".repeat(200));
    for line in [
        "",
        "alice",
        "alice e",
        "carol a deposit 1",
        "alice  a",
        &long,
    ] {
        assert_eq!(owner.ask(line), format!("unreadable {line}"));
    }
    for rest in ["e deposit", "f deposit x", "g deposit 1 2", "h deposit -9"] {
        let id = &rest[..1];
        let expected = format!("alice {id} refused:71");
        assert_eq!(owner.ask(&format!("alice {rest}")), expected);
    }
    // It answers what it was asked before it ends.
    owner.say("bob z withdraw 1");
    assert_eq!(owner.finish(), (vec!["bob z accepted:4".to_string()], true));
    assert_eq!(changes(&cluster, ALICE), [100, -30, 1]);
    assert_eq!(changes(&cluster, BOB), [5, -1]);
}

#[test]
fn a_command_that_was_saved_but_not_answered_happens_once() {
    let cluster = Cluster::new(&[TENANT], 1000);
    let mut owner = Owner::start(&cluster);
    owner.sorted(2);
    assert_eq!(owner.ask("alice a deposit 10"), "alice a accepted:10");
    owner.kill();

    let mut owner = Owner::killed_at_first_save(&cluster);
    assert_eq!(owner.sorted(2), ["open alice 1", "open bob 0"]);
    owner.say("alice b withdraw 10");
    assert_eq!(owner.next(), None);

    // The next owner knows about it, and repeats the answer nobody got. By
    // itself it would now refuse, because the money is gone.
    let mut owner = Owner::start(&cluster);
    assert_eq!(owner.sorted(2), ["open alice 2", "open bob 0"]);
    assert_eq!(owner.ask("alice b withdraw 10"), "alice b accepted:0");
    assert_eq!(owner.ask("alice c withdraw 10"), "alice c refused:0");
    drop(owner);
    assert_eq!(changes(&cluster, ALICE), [10, -10]);
}

#[test]
fn an_owner_that_was_frozen_cannot_answer_when_it_wakes_up() {
    let cluster = Cluster::with_lease(&[TENANT], 1000, 1000);
    let mut first = Owner::start(&cluster);
    first.sorted(2);
    assert_eq!(first.ask("alice a deposit 10"), "alice a accepted:10");
    let mut second = Owner::start(&cluster);
    first.signal("STOP");
    assert_eq!(second.sorted(2), ["open alice 1", "open bob 0"]);
    assert_eq!(second.ask("alice b withdraw 10"), "alice b accepted:0");
    // The first one wakes up and still believes that there are 10.
    first.say("alice c withdraw 10");
    first.signal("CONT");
    let said = first.sorted(3);
    let lost = |line: &str, name| line.starts_with(&format!("lost {name} Refused(StaleEpoch"));
    // It may find out from the lease before it reads the command, or after.
    assert!(
        ["alice c unknown", "alice c closed"].contains(&&said[0][..]),
        "{said:?}"
    );
    assert!(lost(&said[1], "alice") && lost(&said[2], "bob"), "{said:?}");
    assert_eq!(first.ask("alice d deposit 1"), "alice d closed");
    assert_eq!(second.ask("alice c withdraw 10"), "alice c refused:0");
    drop((first, second));
    assert_eq!(changes(&cluster, ALICE), [10, -10]);
}

#[test]
fn a_standby_waits_for_a_live_owner_and_follows_at_once() {
    let cluster = Cluster::with_lease(&[TENANT], 1000, 20_000);
    let mut first = Owner::start(&cluster);
    first.sorted(2);
    let mut standby = Owner::start(&cluster);
    assert_eq!(first.ask("alice a deposit 10"), "alice a accepted:10");
    assert_eq!(standby.ask("alice a deposit 10"), "alice a busy");
    // An orderly end hands over long before the lease would.
    let start = std::time::Instant::now();
    assert_eq!(first.finish(), (vec![], true));
    assert_eq!(standby.sorted(2), ["open alice 1", "open bob 0"]);
    assert!(start.elapsed().as_secs() < 10, "{:?}", start.elapsed());
    assert_eq!(standby.ask("alice a deposit 10"), "alice a accepted:10");
    assert_eq!(standby.ask("alice b deposit 1"), "alice b accepted:11");
}

#[test]
fn a_long_history_is_read_and_an_unreadable_one_is_refused() {
    let cluster = Cluster::new(&[TENANT], 1000);
    let write = |key, texts: &[&str]| {
        let mut stream = journal(&cluster, key);
        let (epoch, mut head) = stream.take().unwrap();
        for (n, texts) in texts.chunks(256).enumerate() {
            let event = |text: &&str| Event {
                kind: 1,
                schema: 1,
                payload: text.as_bytes().to_vec(),
            };
            let events: Vec<_> = texts.iter().map(event).collect();
            let append = Append {
                epoch,
                expected: head,
                operation: &format!("import-{n}"),
                request: b"import",
                events: &events,
                receipt: b"",
                outbox: &[],
            };
            head = stream.append(&append).unwrap().receipt().head;
        }
    };
    // More than a mailbox holds.
    write(ALICE, &["3"; 1500]);
    write(BOB, &["3", "three"]);
    let mut owner = Owner::start(&cluster);
    let said = owner.sorted(2);
    assert!(said[0].starts_with("lost bob "), "{said:?}");
    assert_eq!(said[1], "open alice 1500");
    assert_eq!(owner.ask("alice a withdraw 1"), "alice a accepted:4499");
    assert_eq!(owner.ask("bob a deposit 1"), "bob a closed");
}

#[test]
fn a_new_owner_starts_from_the_last_snapshot() {
    let cluster = Cluster::new(&[TENANT], 1000);
    let mut owner = Owner::start(&cluster);
    owner.sorted(2);
    for n in 1..=103 {
        let answer = owner.ask(&format!("alice {n} deposit 1"));
        assert_eq!(answer, format!("alice {n} accepted:{n}"));
    }
    owner.finish();
    let found = journal(&cluster, ALICE).snapshot().unwrap().unwrap();
    assert_eq!((found.sequence, &found.state[..]), (100, &b"v1:100"[..]));

    let mut owner = Owner::start(&cluster);
    let mut said: Vec<_> = std::iter::from_fn(|| owner.line())
        .filter(|line| !line.starts_with("waiting "))
        .take(3)
        .collect();
    said.sort();
    assert_eq!(said, ["open alice 103", "open bob 0", "restored alice 100"]);
    assert_eq!(owner.ask("alice a deposit 7"), "alice a accepted:110");
    // Commands from before the snapshot are still known.
    assert_eq!(owner.ask("alice 5 deposit 1"), "alice 5 accepted:5");
    owner.finish();

    // A form that this program does not know, and one that is not text.
    for state in [&b"v2:999"[..], b"v1:999 1", b"v1:x", b"\xff"] {
        let mut stream = journal(&cluster, ALICE);
        let (epoch, sequence) = stream.take().unwrap();
        let snapshot = Snapshot {
            sequence,
            epoch,
            schema: 1,
            state: state.to_vec(),
        };
        stream.save_snapshot(&snapshot).unwrap();
        stream.release(epoch).unwrap();
        let mut owner = Owner::start(&cluster);
        owner.sorted(2);
        assert_eq!(owner.ask("alice b withdraw 0"), "alice b refused:110");
        owner.finish();
    }
}
