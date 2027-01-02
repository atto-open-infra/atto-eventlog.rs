//! Several commands of one owner in one request.
mod support;

use atto_eventlog::{command, Append, Appended, Error as JournalError};
use atto_eventlog_net::{Error, Stream};
use std::thread;
use std::time::Duration;
use support::*;

/// Not a test by itself: the others run this binary again as a node.
#[test]
fn node_process() {
    support::node_process();
}

fn each(owner: &mut Stream, epoch: i64, from: i64, to: i64) -> Results {
    add_each(owner, epoch, from, to - from)
}

fn names(to: i64) -> Vec<String> {
    (0..to).map(|n| format!("op{n}")).collect()
}

#[test]
fn several_commands_take_effect_one_by_one() {
    let cluster = Cluster::new(&["acme", "other"], 1000);
    let mut owner = cluster.stream("acme", 1);
    let (epoch, _) = owner.take().unwrap();
    assert!(each(&mut owner, epoch, 0, 0).is_empty());
    // More than fit in one request.
    for (at, one) in each(&mut owner, epoch, 0, 150).into_iter().enumerate() {
        assert!(
            matches!(&one, Ok(Appended::Committed(r)) if r.head == at as i64 + 1
                && r.reply == format!("op{at}").as_bytes()),
            "{at}: {one:?}"
        );
    }
    assert_eq!(payloads(&mut owner), names(150));

    // Again, and some more: each has its own answer.
    let again = each(&mut owner, epoch, 148, 152);
    assert!(matches!(
        again[..],
        [
            Ok(Appended::Replayed(_)),
            Ok(Appended::Replayed(_)),
            Ok(Appended::Committed(_)),
            Ok(Appended::Committed(_)),
        ]
    ));
    // A gap. Nothing after it can be saved.
    for one in each(&mut owner, epoch, 153, 156) {
        let head = JournalError::SequenceConflict { head: 152 };
        assert!(
            matches!(&one, Err(Error::Refused(e)) if format!("{e:?}") == format!("{head:?}")),
            "{one:?}"
        );
    }

    // After one that is not allowed, no other is sent.
    let good = Append {
        epoch,
        expected: 152,
        operation: "op152",
        request: b"op152",
        events: &[],
        receipt: b"",
        outbox: &[],
    };
    let good = command::append(&stream("acme", 1), &good).unwrap();
    let foreign = command::delivered(
        &stream("other", 1),
        1,
        &atto_eventlog::Effect {
            operation: "x".into(),
            position: 0,
            payload: vec![],
        },
    );
    for bad in [foreign, vec![1, 2, 3]] {
        for one in owner.client.submit_each(&[bad, good.clone()]) {
            assert!(matches!(one, Err(Error::Forbidden)));
        }
    }
    let found = owner.resolve(epoch, "op152", b"op152").unwrap();
    assert!(found.is_none(), "{found:?}");

    // An owner that was replaced can save none.
    owner.release(epoch).unwrap();
    let (_, head) = cluster.stream("acme", 1).take().unwrap();
    for one in each(&mut owner, epoch, head, head + 3) {
        let stale = matches!(&one, Err(Error::Refused(JournalError::StaleEpoch { .. })));
        assert!(stale, "{one:?}");
    }
    assert_eq!(payloads(&mut owner), names(152));
}

#[test]
fn nothing_is_lost_or_saved_twice_when_leaders_die() {
    let mut cluster = Cluster::new(&["acme"], 1000);
    let mut owner = cluster.stream("acme", 1);
    owner.client.patience = Duration::from_secs(30);
    let (epoch, _) = owner.take().unwrap();
    const ALL: i64 = 3000;
    thread::scope(|scope| {
        let owner = &mut owner;
        let writer = scope.spawn(move || {
            for from in (0..ALL).step_by(20) {
                for (at, one) in each(owner, epoch, from, from + 20).into_iter().enumerate() {
                    let head = from + at as i64 + 1;
                    assert!(
                        matches!(&one, Ok(Appended::Committed(r)) if r.head == head),
                        "{head}: {one:?}"
                    );
                }
            }
        });
        let mut killed = 0;
        while !writer.is_finished() && killed < 4 {
            let leader = cluster.leader(&[1, 2, 3, 4, 5]);
            cluster.kill(leader);
            thread::sleep(Duration::from_millis(300));
            cluster.start(leader);
            killed += 1;
        }
        writer.join().unwrap();
        assert!(killed > 0);
    });
    assert_eq!(payloads(&mut owner), names(ALL));
}
