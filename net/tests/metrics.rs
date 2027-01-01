//! The numbers that nodes write for operators.
mod support;

use std::collections::BTreeMap;
use support::*;

/// Not a test by itself: the others run this binary again as a node.
#[test]
fn node_process() {
    support::node_process();
}

/// Each name, with its labels, and its value.
fn read(cluster: &Cluster, id: u64) -> Option<BTreeMap<String, f64>> {
    let text = std::fs::read_to_string(cluster.dir(id).join("numbers.prom")).ok()?;
    let lines = text.lines().filter(|line| !line.starts_with('#'));
    Some(
        lines
            .map(|line| {
                let (name, value) = line.rsplit_once(' ').unwrap();
                let name = name.replace(&format!("group=\"accounts\",node=\"{id}\""), "");
                (
                    name.replace("atto_eventlog_", ""),
                    value.parse::<f64>().unwrap(),
                )
            })
            .collect(),
    )
}

#[test]
fn every_node_writes_what_an_operator_needs() {
    let mut cluster = Cluster::new(&["acme"], 16);
    for id in 1..=5 {
        let conf = cluster.dir(id).join("node.conf");
        let text = std::fs::read_to_string(&conf).unwrap();
        // Node 5 cannot write there, and works nevertheless.
        let file = if id == 5 {
            "no/such/place"
        } else {
            "numbers.prom"
        };
        std::fs::write(conf, format!("{text}metrics {file}\n")).unwrap();
        cluster.kill(id);
        cluster.start(id);
        cluster.reaches(id, 0);
    }
    let mut owner = cluster.stream("acme", 1);
    let (epoch, _) = owner.take().unwrap();
    for n in 0..30 {
        add(&mut owner, epoch, n, &format!("{n}")).unwrap();
    }
    let seen = owner.client.seen() as f64;
    let all = eventually("numbers", || {
        let all: Option<Vec<_>> = (1..=4).map(|id| read(&cluster, id)).collect();
        all.filter(|all| all.iter().all(|one| one["applied_index{}"] >= seen))
    });
    for one in &all {
        assert_eq!(one["voters{}"], 5.0);
        assert!(one["journal_bytes{}"] > 4096.0);
        assert!(one["commands_total{}"] >= 1.0);
        // The buckets count upwards, and the last one has all.
        let count = one["commit_seconds_count{}"];
        assert_eq!(one["commit_seconds_bucket{,le=\"+Inf\"}"], count);
        assert!(
            one["commit_seconds_bucket{,le=\"0.005\"}"] <= one["commit_seconds_bucket{,le=\"1\"}"]
        );
    }
    cluster.reaches(5, owner.client.seen());
    assert!(cluster.running(5));
    eventually("a note", || {
        cluster.log(5).contains("cannot write").then_some(())
    });
    // Nothing in it tells who the clients are or what they store.
    let text = std::fs::read_to_string(cluster.dir(1).join("numbers.prom")).unwrap();
    assert!(!text.contains("acme"));
}
