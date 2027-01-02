//! A transfer between two groups of five nodes is stopped at every step. Nodes lose power
//! there, and the program that makes the transfer either goes on or is gone.
//! `groups.rs` has the same faults at random times and with rivals.
mod support;

use atto_eventlog::{Decision, Preparation};
use atto_eventlog_net::{Error, Stream};
use std::time::Duration;
use support::bank::{id, settle, Account};
use support::*;

const ALL: [u64; 5] = [1, 2, 3, 4, 5];
const START: i64 = 100;
const SUM: i64 = 30;

#[test]
fn node_process() {
    support::node_process();
}

/// How far a step came before the power went.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Moment {
    /// No node has heard of it.
    Before,
    /// Only the leader has stored it. That is lost if the others go on without this node,
    /// and kept if they were frozen and need it to choose a leader.
    OnLeader,
    /// It is committed, but the program does not hear that.
    Stored,
}

#[derive(Clone, Copy, Debug)]
struct Case {
    /// 0: the receiver prepares. 1: the home decides. 2: the receiver follows.
    step: usize,
    moment: Moment,
    /// Both groups lose all nodes, or the group of this step loses its leader.
    everything: bool,
    /// The program goes on. Otherwise new owners find what it left.
    stays: bool,
    /// The home pays. Otherwise it cancels.
    pays: bool,
}

impl Case {
    /// Whether the money must have moved.
    fn moves(&self) -> bool {
        let stored = match self.moment {
            Moment::Before => false,
            Moment::OnLeader => self.everything,
            Moment::Stored => true,
        };
        self.pays && (self.stays || self.step == 2 || (self.step == 1 && stored))
    }
}

struct Transfer {
    operation: String,
    /// The home in group 0 and the receiver in group 1.
    accounts: [Account; 2],
    pays: bool,
}

impl Transfer {
    fn owners(clusters: &[Cluster; 2], key: i64) -> [Account; 2] {
        [0, 1].map(|n| {
            let mut stream = clusters[n].stream("acme", key);
            stream.client.patience = Duration::from_secs(30);
            Account {
                epoch: stream.take().unwrap().0,
                stream,
                history: vec![],
            }
        })
    }

    fn step(&mut self, step: usize) -> Result<(), Error> {
        let (operation, id) = (&self.operation, id(&self.operation));
        let [home, receiver] = &mut self.accounts;
        match (step, self.pays) {
            (0, _) => {
                let promise = receiver.change(operation, SUM, |s, a| s.prepare(a, b"home"))?;
                assert_eq!(promise, Preparation::Waiting);
                Ok(())
            }
            (1, true) => home.change(operation, -SUM, |s, a| s.append(a).map(drop)),
            (1, false) => home.follow(&id, Decision::Cancelled),
            (_, true) => receiver.follow(&id, Decision::Committed),
            (_, false) => receiver.follow(&id, Decision::Cancelled),
        }
    }
}

/// Returns the two balances at the end.
fn run(clusters: &mut [Cluster; 2], key: i64, case: Case) -> [i64; 2] {
    let mut transfer = Transfer {
        operation: format!("transfer-{key}"),
        accounts: Transfer::owners(clusters, key),
        pays: case.pays,
    };
    for account in &mut transfer.accounts {
        let opened = account.change("open", START, |s, append| s.append(append).map(drop));
        opened.unwrap();
        account.read().unwrap();
    }
    (0..case.step).for_each(|step| transfer.step(step).unwrap());

    let group = usize::from(case.step != 1);
    let leader = clusters[group].leader(&ALL);
    match case.moment {
        Moment::Before => {}
        Moment::Stored => transfer.step(case.step).unwrap(),
        Moment::OnLeader => {
            if case.everything {
                // They choose no other leader, so nothing newer takes the place of this step.
                let others = ALL.into_iter().filter(|id| *id != leader);
                others.for_each(|id| clusters[group].signal(id, "STOP"));
            } else {
                clusters[group].split(&[leader], false);
            }
            let mut client = clusters[group].client_of("acme", leader);
            client.patience = Duration::from_millis(300);
            let alone = Stream::new(client, support::stream("acme", key));
            let account = &mut transfer.accounts[group];
            let usual = std::mem::replace(&mut account.stream, alone);
            let lost = transfer.step(case.step).unwrap_err();
            transfer.accounts[group].stream = usual;
            assert!(matches!(lost, Error::Unknown), "{case:?}: {lost:?}");
        }
    }

    let down: Vec<(usize, u64)> = match case.everything {
        true => ALL.iter().flat_map(|id| [(0, *id), (1, *id)]).collect(),
        false => vec![(group, leader)],
    };
    down.iter().for_each(|(n, id)| clusters[*n].kill(*id));
    clusters[group].split(&[leader], true);
    if case.everything {
        // These three need the vote of the old leader, who refuses a shorter log than its
        // own. So what only it has stored is kept.
        let first: Vec<_> = ALL.into_iter().filter(|id| *id != leader).take(2).collect();
        let early = |n: usize, id: u64| n != group || id == leader || first.contains(&id);
        let (now, later): (Vec<_>, Vec<_>) = down.iter().partition(|(n, id)| early(*n, *id));
        now.iter().for_each(|(n, id)| clusters[*n].start(*id));
        clusters[group].leader(&[leader, first[0], first[1]]);
        later.iter().for_each(|(n, id)| clusters[*n].start(*id));
    }

    if case.stays {
        for step in case.step..3 {
            transfer.step(step).unwrap();
        }
    }
    let [mut home, mut receiver] = Transfer::owners(clusters, key);
    let waits = receiver.stream.in_doubt().unwrap();
    assert!(waits.is_none() || !case.stays);
    if let Some(waits) = waits {
        assert_eq!(waits.id, id(&transfer.operation));
        let decision = settle(&mut home, &waits.id).unwrap();
        receiver.follow(&waits.id, decision).unwrap();
    }
    if !case.everything {
        clusters[group].start(leader);
    }

    let mut balances = [0; 2];
    for (n, account) in [&mut home, &mut receiver].into_iter().enumerate() {
        account.read().unwrap();
        balances[n] = account.balance();
        assert_eq!(account.stream.in_doubt().unwrap(), None);
        // The one that was away learns the same.
        let seen = account.stream.client.seen();
        let known: Vec<_> = (account.history.iter())
            .map(|(operation, amount)| format!("{operation} {amount}"))
            .collect();
        for id in ALL {
            clusters[n].reaches(id, seen);
            let client = clusters[n].client_of("acme", id);
            let mut one = Stream::new(client, support::stream("acme", key));
            assert_eq!(payloads(&mut one), known, "node {id}");
        }
    }
    balances
}

fn stop_at(step: usize) {
    let mut clusters = [Cluster::new(&["acme"], 1000), Cluster::new(&["acme"], 1000)];
    // All nodes must be up for the first command of this kind in each group.
    for account in &mut Transfer::owners(&clusters, 0) {
        account.follow(&id("first"), Decision::Cancelled).unwrap();
    }
    let (mut key, mut times) = (0, 0);
    for moment in [Moment::Before, Moment::OnLeader, Moment::Stored] {
        for bits in 0..8 {
            let case = Case {
                step,
                moment,
                everything: bits & 1 > 0,
                stays: bits & 2 > 0,
                pays: bits & 4 > 0,
            };
            key += 1;
            let balances = run(&mut clusters, key, case);
            let moved = balances == [START - SUM, START + SUM];
            assert!(moved || balances == [START; 2], "{case:?}: {balances:?}");
            assert_eq!(moved, case.moves(), "{case:?}");
            times += usize::from(moved);
        }
    }
    println!("step {step}: {key} cases, the money moved in {times}");
}

#[test]
fn nodes_lose_power_while_the_receiver_prepares() {
    stop_at(0);
}

#[test]
fn nodes_lose_power_while_the_home_decides() {
    stop_at(1);
}

#[test]
fn nodes_lose_power_while_the_receiver_follows() {
    stop_at(2);
}
