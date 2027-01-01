//! Money moves between two groups of five nodes that know nothing of each other, while
//! nodes of both fail and the programs that move it vanish.
//! `ATTO_CHAOS_SECONDS` and `ATTO_CHAOS_SEED` mean the same as in `chaos.rs`.
mod support;

use atto_eventlog::{
    Append, Decision, Error as JournalError, Event, Preparation, StreamId, TransactionId,
};
use atto_eventlog_net::{Error, Stream};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};
use support::faults::{disturb, Random};
use support::*;

/// Accounts of each group. The first ones belong to group 0.
const EACH: usize = 2;
const START: i64 = 100;
const RIVALS: u64 = 3;

#[test]
fn node_process() {
    support::node_process();
}

fn id(operation: &str) -> TransactionId {
    TransactionId::new(operation, operation.as_bytes())
}

/// An account as its owner knows it.
struct Account {
    stream: Stream,
    epoch: i64,
    history: Vec<(String, i64)>,
}

impl Account {
    fn all(clusters: &[Cluster; 2]) -> Vec<Self> {
        let of = |n: usize| Self {
            stream: clusters[n / EACH].stream("acme", n as i64),
            epoch: 0,
            history: vec![],
        };
        (0..2 * EACH).map(of).collect()
    }

    fn balance(&self) -> i64 {
        self.history.iter().map(|(_, amount)| amount).sum()
    }

    fn read(&mut self) -> Result<(), Error> {
        self.history.clear();
        loop {
            let page = self.stream.read(self.history.len() as i64, 100)?;
            if page.is_empty() {
                return Ok(());
            }
            for one in page {
                let text = String::from_utf8(one.event.payload).unwrap();
                let (operation, amount) = text.split_once(' ').unwrap();
                let entry = (operation.into(), amount.parse().unwrap());
                self.history.push(entry);
            }
        }
    }

    fn change<T>(
        &mut self,
        operation: &str,
        amount: i64,
        work: impl FnOnce(&mut Stream, &Append) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let event = Event {
            kind: 1,
            schema: 1,
            payload: format!("{operation} {amount}").into_bytes(),
        };
        let append = Append {
            epoch: self.epoch,
            expected: self.history.len() as i64,
            operation,
            request: operation.as_bytes(),
            events: &[event],
            receipt: b"",
            outbox: &[],
        };
        work(&mut self.stream, &append)
    }

    fn follow(&mut self, id: &TransactionId, decision: Decision) -> Result<(), Error> {
        match decision {
            Decision::Committed => self.stream.commit_prepared(self.epoch, id),
            Decision::Cancelled => self.stream.cancel(self.epoch, id, b"no"),
        }
        .map(drop)
    }
}

/// The decision of a home. If there is none, take the home and cancel.
fn settle(home: &mut Account, id: &TransactionId) -> Result<Decision, Error> {
    loop {
        if let Some((decision, _)) = home.stream.decision(id)? {
            return Ok(decision);
        }
        (home.epoch, _) = home.stream.take()?;
        match home.stream.cancel(home.epoch, id, b"no") {
            Ok(_) => return Ok(Decision::Cancelled),
            // It has just committed.
            Err(Error::Refused(JournalError::OperationConflict)) => {}
            Err(error) => return Err(error),
        }
    }
}

/// Become the owner of an account that waits for nothing.
fn take(accounts: &mut [Account], n: usize, told: &mut Told) -> Result<(), Error> {
    accounts[n].stream.client.patience = Duration::from_secs(4);
    (accounts[n].epoch, _) = accounts[n].stream.take()?;
    if let Some(waits) = accounts[n].stream.in_doubt()? {
        let home = waits.home[0] as usize;
        accounts[home].stream.client.patience = Duration::from_secs(4);
        let decision = settle(&mut accounts[home], &waits.id)?;
        accounts[n].follow(&waits.id, decision)?;
        *told
            .found
            .entry(decision == Decision::Committed)
            .or_insert(0) += 1;
    }
    accounts[n].read()
}

#[derive(Default)]
struct Told {
    /// Whether the home said that the money moved.
    decided: BTreeMap<String, bool>,
    /// Transactions of others that an owner found and finished, by decision.
    found: BTreeMap<bool, usize>,
    vanished: usize,
}

/// One transfer. An error means that this program does not know how it ends. It must
/// not need to: the next owners find out.
fn transfer(
    accounts: &mut [Account],
    (from, to): (usize, usize),
    operation: &str,
    random: &mut Random,
    told: &mut Told,
) -> Result<(), Error> {
    // Always in the same order, so that two rivals do not wait for each other.
    take(accounts, from.min(to), told)?;
    take(accounts, from.max(to), told)?;
    let sum = 1 + random.below(60) as i64;
    for account in [from, to] {
        // Often too short for a second try.
        accounts[account].stream.client.patience = Duration::from_millis(50 + random.below(1500));
    }
    let home = [from as u8];
    let promise = accounts[to].change(operation, sum, |s, append| s.prepare(append, &home))?;
    assert_eq!(promise, Preparation::Waiting);
    if random.below(5) == 0 {
        told.vanished += 1;
        return Ok(());
    }
    let id = id(operation);
    let paid = match accounts[from].balance() >= sum {
        true => accounts[from].change(operation, -sum, |s, append| s.append(append).map(drop)),
        false => {
            let epoch = accounts[from].epoch;
            accounts[from].stream.cancel(epoch, &id, b"no").map(drop)
        }
    };
    // Now and then the answer gets lost after the home has decided.
    let paid = match random.below(5) {
        0 => paid.and(Err(Error::Unknown)),
        _ => paid,
    };
    paid?;
    let moved = accounts[from].balance() >= sum;
    told.decided.insert(operation.into(), moved);
    if random.below(5) == 0 {
        told.vanished += 1;
        return Ok(());
    }
    let decision = match moved {
        true => Decision::Committed,
        false => Decision::Cancelled,
    };
    accounts[to].follow(&id, decision)
}

fn trade(mut accounts: Vec<Account>, name: u64, seed: u64, stop: &AtomicBool) -> (Told, usize) {
    let mut random = Random(seed * 1000 + name);
    let (mut told, mut unknown, mut next) = (Told::default(), 0, 0);
    while !stop.load(Ordering::Acquire) {
        // Between the groups in both directions, and now and then inside one.
        let from = random.below(2 * EACH as u64) as usize;
        let to = (from + 1 + random.below(2 * EACH as u64 - 1) as usize) % (2 * EACH);
        let operation = format!("{name}-{next}");
        next += 1;
        match transfer(
            &mut accounts,
            (from, to),
            &operation,
            &mut random,
            &mut told,
        ) {
            Ok(()) => {}
            Err(
                Error::Unknown
                | Error::Unavailable
                | Error::Held
                | Error::Outdated(_)
                | Error::Refused(
                    JournalError::StaleEpoch { .. }
                    | JournalError::SequenceConflict { .. }
                    | JournalError::Reserved
                    | JournalError::NotPrepared
                    | JournalError::OperationConflict,
                ),
            ) => unknown += 1,
            Err(other) => panic!("{operation}: {other:?}"),
        }
    }
    (told, unknown)
}

#[test]
fn money_moves_between_groups_completely_or_not_at_all() {
    let seconds = std::env::var("ATTO_CHAOS_SECONDS").map_or(20, |s| s.parse().unwrap());
    let seed = std::env::var("ATTO_CHAOS_SEED").map_or(1, |s| s.parse().unwrap());
    let mut clusters = [Cluster::new(&["acme"], 32), Cluster::new(&["acme"], 32)];
    for (n, account) in Account::all(&clusters).iter_mut().enumerate() {
        (account.epoch, _) = account.stream.take().unwrap();
        let open = format!("open-{n}");
        let opened = account.change(&open, START, |s, append| s.append(append).map(drop));
        opened.unwrap();
    }
    let stop = AtomicBool::new(false);
    let rivals: Vec<_> = (0..RIVALS).map(|_| Account::all(&clusters)).collect();
    let (faults, told) = thread::scope(|scope| {
        let stop = &stop;
        let threads: Vec<_> = (0..)
            .zip(rivals)
            .map(|(name, accounts)| scope.spawn(move || trade(accounts, name, seed, stop)))
            .collect();
        let end = Stop(stop);
        let until = Instant::now() + Duration::from_secs(seconds);
        let faults: Vec<_> = (clusters.iter_mut().zip([seed, seed + 500]))
            .map(|(cluster, seed)| scope.spawn(move || disturb(cluster, &mut Random(seed), until)))
            .collect();
        let faults: Vec<_> = faults.into_iter().map(|f| f.join().unwrap()).collect();
        drop(end);
        let told: Vec<_> = threads.into_iter().map(|t| t.join().unwrap()).collect();
        (faults, told)
    });

    // New owners finish what is open. After this nobody else can commit.
    let (mut last, mut end) = (Account::all(&clusters), Told::default());
    for n in 0..last.len() {
        eventually("an account without an owner", || {
            take(&mut last, n, &mut end).ok()
        });
    }
    let mut moved: BTreeMap<&str, Vec<i64>> = BTreeMap::new();
    for (n, account) in last.iter_mut().enumerate() {
        // `settle` may have given it another owner. Nothing else may have changed.
        account.read().unwrap();
        assert_eq!(account.stream.in_doubt().unwrap(), None);
        let seen = account.stream.client.seen();
        for id in &faults[n / EACH].1 {
            let cluster = &mut clusters[n / EACH];
            assert!(cluster.running(*id), "node {id} stopped");
            cluster.reaches(*id, seen);
            let client = cluster.client_of("acme", *id);
            let stream: StreamId = support::stream("acme", n as i64);
            let all = payloads(&mut Stream::new(client, stream));
            let known: Vec<_> = (account.history.iter())
                .map(|(operation, amount)| format!("{operation} {amount}"))
                .collect();
            assert_eq!(all, known, "node {id}");
        }
    }
    let mut total = 0;
    for (n, account) in last.iter().enumerate() {
        let mut balance = 0;
        for (operation, amount) in &account.history {
            balance += amount;
            assert!(balance >= 0, "account {n} after {operation}");
            if !operation.starts_with("open-") {
                moved.entry(operation).or_default().push(*amount);
            }
        }
        total += balance;
    }
    for (operation, amounts) in &moved {
        let whole = amounts.len() == 2 && amounts[0] == -amounts[1];
        assert!(whole, "{operation}: {amounts:?}");
    }
    assert_eq!(total, 2 * EACH as i64 * START);
    let mut decided = 0;
    for (operation, was_moved) in told.iter().flat_map(|(t, _)| &t.decided) {
        assert_eq!(
            moved.contains_key(&operation[..]),
            *was_moved,
            "{operation}"
        );
        decided += 1;
    }
    let found = |moved| {
        let of = |t: &Told| t.found.get(&moved).copied().unwrap_or(0);
        told.iter().map(|(t, _)| of(t)).sum::<usize>() + of(&end)
    };
    eprintln!(
        "{:?} {:?}; {} transfers, {decided} decisions told, {} without an end, {} programs vanished, others finished {} and cancelled {}",
        faults[0].0,
        faults[1].0,
        moved.len(),
        told.iter().map(|(_, unknown)| unknown).sum::<usize>(),
        told.iter().map(|(t, _)| t.vanished).sum::<usize>(),
        found(true),
        found(false),
    );
    assert!(!moved.is_empty() && found(true) + found(false) > 0);
}
