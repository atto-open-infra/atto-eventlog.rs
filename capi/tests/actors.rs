//! Event-sourced actors, compiled by atto-source.llvm, that keep their state on five
//! nodes. Needs the host from build.sh in ATTO_ACTOR_HOST. ATTO_CHAOS_SECONDS and
//! ATTO_CHAOS_SEED are optional. The host can also come from another compiler, and
//! ATTO_ACTOR_CHECKS says how many checks it has, if not 9.
mod support;

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};
use support::nodes::Cluster;
use support::owners::{balance, host, number, Accounts, Owner, Random};
use support::{directory, TENANT};

/// Not a test by itself: the others run this binary again as a node.
#[test]
fn node_process() {
    support::nodes::node_process();
}

/// The same checks that the host runs on a local file, with one tenant for each.
#[test]
fn the_service_works_as_on_a_local_disk() {
    let tenants: Vec<String> = (0..=20).map(|n| format!("check-{n}.db")).collect();
    let tenants: Vec<&str> = tenants.iter().map(String::as_str).collect();
    let cluster = Cluster::with_lease(&tenants, 1000, 1000);
    let mut checks = PathBuf::new();
    for name in tenants {
        checks = directory(&cluster, name, &format!("checks/{name}"));
    }
    let output = Command::new(host())
        .arg("check")
        .arg(checks.parent().unwrap())
        .stderr(Stdio::inherit())
        .output()
        .unwrap();
    let text = String::from_utf8(output.stdout).unwrap();
    println!("{text}");
    assert!(output.status.success());
    let checks = number("ATTO_ACTOR_CHECKS", 9) as usize;
    assert_eq!(text.matches("ok ").count(), checks);
}

#[test]
fn an_owner_that_was_frozen_stops_when_it_wakes_up() {
    let cluster = Cluster::with_lease(&[TENANT], 1000, 1000);
    let dir = directory(&cluster, TENANT, "owner");
    let mut accounts = Accounts::default();
    let old = Owner::start(&dir, 3);
    let second = Duration::from_secs(1);
    while accounts.acknowledged < 30 {
        accounts.hear(&old.line(60 * second).expect("the owner says nothing"));
    }

    // It is there, so the next one waits.
    let new = Owner::start(&dir, 3);
    let end = Instant::now() + 3 * second;
    while Instant::now() < end {
        if let Some(line) = old.line(second) {
            accounts.hear(&line);
        }
    }
    assert!(new.line(second / 10).is_none());

    old.signal("STOP");
    while let Some(line) = old.line(second / 10) {
        accounts.hear(&line);
    }
    let (before, mut opened) = (accounts.acknowledged, BTreeMap::new());
    while accounts.acknowledged < before + 30 || opened.len() < 3 {
        let line = new.line(60 * second);
        let line = line.expect("the next owner says nothing");
        accounts.hear(&line);
        opened.entry(line.name).or_insert(line.commands);
    }
    old.signal("CONT");
    let mut lost = 0;
    while lost < 3 {
        let line = old.line(60 * second).expect("the old owner says nothing");
        if line.kind == "lost" {
            lost += 1;
            continue;
        }
        // The nodes stored this one before the next owner came.
        assert!(
            line.kind == "ack" && line.commands <= opened[&line.name],
            "{line:?}"
        );
        assert_eq!(line.balance, balance(line.commands));
    }
    assert!(old.line(second).is_none());
    drop(old);
    accounts.kill(new);
    accounts.check(|| cluster.client(TENANT), &dir);
}

#[test]
fn every_acknowledged_command_is_in_the_journal_once() {
    const ACCOUNTS: usize = 8;
    host();
    let seed = number("ATTO_CHAOS_SEED", 1);
    let end = Instant::now() + Duration::from_secs(number("ATTO_CHAOS_SECONDS", 20));
    println!("seed {seed}");
    let mut random = Random(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let mut cluster = Cluster::new(&[TENANT], 40);
    let dir = directory(&cluster, TENANT, "owner");
    let mut accounts = Accounts::default();
    let (mut owners, mut nodes, mut down) = (0, 0, None);
    while Instant::now() < end {
        let owner = Owner::start(&dir, ACCOUNTS);
        let first = owner.line(Duration::from_secs(60));
        accounts.hear(&first.expect("the owner says nothing"));
        // Kill a node while the owner works, and now and then the leader.
        let stop = Instant::now() + Duration::from_millis(random.below(3000));
        let mut change = Instant::now() + Duration::from_millis(random.below(1500));
        while let Some(wait) = stop.checked_duration_since(Instant::now()) {
            if let Some(line) = owner.line(wait.min(Duration::from_millis(20))) {
                accounts.hear(&line);
            }
            if Instant::now() < change {
                continue;
            }
            change = stop;
            match down.take() {
                Some(id) => cluster.start(id),
                None => {
                    let id = random.below(5) + 1;
                    cluster.kill(id);
                    nodes += 1;
                    down = Some(id);
                }
            }
        }
        accounts.kill(owner);
        owners += 1;
    }
    if let Some(id) = down {
        cluster.start(id);
    }
    let effects = accounts.check(|| cluster.client(TENANT), &dir);
    println!(
        "{} acknowledged commands, {} stored without a reply, {effects} effects, {owners} owners and {nodes} nodes killed",
        accounts.acknowledged, accounts.stored_only
    );
    assert!(
        accounts.acknowledged > 100 && effects > 30 && nodes > 0,
        "nothing was tested"
    );
}
