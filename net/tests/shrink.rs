//! A stopped node gives the free space in its journal back.
mod support;

use atto_eventlog_net::{shrink, Stream};
use support::*;

/// Not a test by itself: the others run this binary again as a node.
#[test]
fn node_process() {
    support::node_process();
}

#[test]
fn a_stopped_node_gives_its_free_space_back_and_goes_on() {
    let mut cluster = Cluster::new(&["acme"], 16);
    let write = |cluster: &Cluster, from: i64, to: i64| {
        std::thread::scope(|scope| {
            for key in 0..8 {
                scope.spawn(move || {
                    let mut owner = cluster.stream("acme", key);
                    let (epoch, head) = owner.take().unwrap();
                    assert_eq!(head, from);
                    for head in from..to {
                        add(&mut owner, epoch, head, &format!("{head:0>100}")).unwrap();
                    }
                });
            }
        });
        let mut last = cluster.stream("acme", 0);
        last.take().unwrap();
        last.client.seen()
    };
    let seen = write(&cluster, 0, 80);
    cluster.reaches(5, seen);

    // Not while it runs, and that does not disturb it.
    let refused = shrink(&cluster.dir(5)).unwrap_err();
    assert!(refused.contains("Is the node stopped"), "{refused}");
    assert!(cluster.running(5));
    cluster.kill(5);
    let told = shrink(&cluster.dir(5)).unwrap();
    let sizes: Vec<u64> = told
        .split_whitespace()
        .filter_map(|word| word.parse().ok())
        .collect();
    assert!(sizes[1] < sizes[0] * 9 / 10, "{told}");

    // It goes on.
    let seen = write(&cluster, 80, 90);
    cluster.start(5);
    cluster.reaches(5, seen);
    for key in 0..8 {
        let mut one = Stream::new(cluster.client_of("acme", 5), stream("acme", key));
        let expected: Vec<_> = (0..90).map(|head| format!("{head:0>100}")).collect();
        assert_eq!(payloads(&mut one), expected);
    }
    // There is nothing to shrink where no node was.
    let empty = tempfile::tempdir().unwrap();
    assert!(shrink(empty.path()).is_err());
}
