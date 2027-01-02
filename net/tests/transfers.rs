//! Money moves between accounts while nodes are killed, frozen, cut off and replaced.
//! `ATTO_CHAOS_SECONDS` and `ATTO_CHAOS_SEED` mean the same as in `chaos.rs`.
mod support;

use atto_eventlog::{
    AllAppended, Append, Error as JournalError, Event, Part, StreamId, TransactionId,
};
use atto_eventlog_net::{Error, Stream};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};
use support::faults::{disturb, Random};
use support::*;

const ACCOUNTS: i64 = 4;
const START: i64 = 100;
const RIVALS: u64 = 4;

#[test]
fn node_process() {
    support::node_process();
}

/// An event is the operation ID and what it adds to the account.
fn entry(operation: &str, amount: i64) -> Event {
    Event {
        kind: 1,
        schema: 1,
        payload: format!("{operation} {amount}").into_bytes(),
    }
}

fn history(account: &mut Stream) -> Result<Vec<(String, i64)>, Error> {
    let mut all = vec![];
    loop {
        let page = account.read(all.len() as i64, 100)?;
        if page.is_empty() {
            return Ok(all);
        }
        for one in page {
            let text = String::from_utf8(one.event.payload).unwrap();
            let (operation, amount) = text.split_once(' ').unwrap();
            all.push((operation.into(), amount.parse().unwrap()));
        }
    }
}

/// An account as its owner knows it.
struct Account {
    stream: Stream,
    id: StreamId,
    epoch: i64,
    head: i64,
    balance: i64,
}

impl Account {
    fn new(cluster: &Cluster, key: i64) -> Self {
        let mut stream = cluster.stream("acme", key);
        stream.client.patience = Duration::from_secs(4);
        Self {
            stream,
            id: support::stream("acme", key),
            epoch: 0,
            head: 0,
            balance: 0,
        }
    }

    fn take(&mut self) -> Result<(), Error> {
        (self.epoch, self.head) = self.stream.take()?;
        // If someone else was faster, there is more, and this owner will be refused.
        let history = history(&mut self.stream)?;
        let known = history.iter().take(self.head as usize);
        self.balance = known.map(|(_, amount)| amount).sum();
        Ok(())
    }

    fn open(&mut self) {
        self.take().unwrap();
        let operation = format!("open-{}", self.epoch);
        let append = Append {
            epoch: self.epoch,
            expected: 0,
            operation: &operation,
            request: b"open",
            events: &[entry(&operation, START)],
            receipt: b"",
            outbox: &[],
        };
        self.head = self.stream.append(&append).unwrap().receipt().head;
        self.balance = START;
    }
}

/// Move money, or refuse for good if there is not enough. True if it moved.
fn transfer(
    from: &mut Account,
    to: &mut Account,
    operation: &str,
    sum: i64,
) -> Result<bool, Error> {
    let enough = from.balance >= sum;
    let events = [[entry(operation, -sum)], [entry(operation, sum)]];
    let receipt: &[u8] = if enough { b"paid" } else { b"refused" };
    let part = |id, epoch, expected, events| Part {
        stream: id,
        epoch,
        expected,
        events: if enough { events } else { &[] },
        receipt,
        outbox: &[],
    };
    let parts = [
        part(&from.id, from.epoch, from.head, &events[0]),
        part(&to.id, to.epoch, to.head, &events[1]),
    ];
    let client = &mut from.stream.client;
    let done = client.append_all(operation, operation.as_bytes(), &parts)?;
    to.stream.client.see(client.seen());
    let receipts = done.receipts();
    assert!(receipts.iter().all(|one| one.reply == receipt));
    let moved = enough as i64;
    assert_eq!(
        receipts.iter().map(|one| one.head).collect::<Vec<_>>(),
        [from.head + moved, to.head + moved]
    );
    (from.head, to.head) = (receipts[0].head, receipts[1].head);
    from.balance -= sum * moved;
    to.balance += sum * moved;
    Ok(enough)
}

#[derive(Default)]
struct Told {
    /// Whether the money moved.
    acknowledged: BTreeMap<String, bool>,
    /// Without an answer, and how many of these had moved money when someone looked.
    unknown: usize,
    found: usize,
    replaced: usize,
}

/// Take two accounts and move money between them until someone else takes one.
fn trade(mut accounts: Vec<Account>, name: u64, seed: u64, stop: &AtomicBool) -> Told {
    let mut random = Random(seed * 1000 + name);
    let (mut told, mut next) = (Told::default(), 0);
    // An operation that got no answer, and the accounts it is about.
    let mut open: Option<(String, usize, usize)> = None;
    while !stop.load(Ordering::Acquire) {
        let (a, b) = match &open {
            Some((_, a, b)) => (*a, *b),
            None => {
                let a = random.below(ACCOUNTS as u64 - 1) as usize;
                let rest = (ACCOUNTS as usize - a - 1) as u64;
                (a, a + 1 + random.below(rest) as usize)
            }
        };
        let (first, second) = accounts.split_at_mut(b);
        let (a_account, b_account) = (&mut first[a], &mut second[0]);
        for account in [&mut *a_account, &mut *b_account] {
            account.stream.client.patience = Duration::from_secs(4);
        }
        if a_account.take().is_err() || b_account.take().is_err() {
            continue;
        }
        if let Some((operation, ..)) = &open {
            let owners = [
                (&b_account.id, b_account.epoch),
                (&a_account.id, a_account.epoch),
            ];
            let client = &mut a_account.stream.client;
            match client.resolve_all(operation, operation.as_bytes(), &owners) {
                Ok(found) => {
                    let found = found.map(|receipts| receipts[0].reply == b"paid");
                    told.found += (found == Some(true)) as usize;
                    // Its owner is gone, so it cannot commit from now on.
                    told.acknowledged
                        .insert(operation.clone(), found == Some(true));
                    open = None;
                }
                Err(_) => continue,
            }
            // That may have changed what this owner knows.
            continue;
        }
        while !stop.load(Ordering::Acquire) {
            let operation = format!("{name}-{next}");
            next += 1;
            let sum = 1 + random.below(60) as i64;
            // Often too short for a second try, so that someone has to look later.
            let patience = Duration::from_millis(50 + random.below(1500));
            for account in [&mut *a_account, &mut *b_account] {
                account.stream.client.patience = patience;
            }
            let result = match random.below(2) {
                0 => transfer(a_account, b_account, &operation, sum),
                _ => transfer(b_account, a_account, &operation, sum),
            };
            match result {
                Ok(moved) => {
                    told.acknowledged.insert(operation, moved);
                }
                Err(Error::Refused(JournalError::Part { error, .. })) => {
                    assert!(
                        matches!(*error, JournalError::StaleEpoch { .. }),
                        "{error:?}"
                    );
                    told.acknowledged.insert(operation, false);
                    told.replaced += 1;
                    thread::sleep(Duration::from_millis(random.below(400)));
                    break;
                }
                Err(Error::Unknown) => {
                    told.unknown += 1;
                    open = Some((operation, a, b));
                    break;
                }
                // Until the first transfer, the leader must hear from every node that it
                // knows this kind of command, and one of them may be down.
                Err(Error::Unavailable | Error::Outdated(_)) => {
                    told.acknowledged.insert(operation, false);
                    break;
                }
                Err(other) => panic!("{name}: {other:?}"),
            }
        }
    }
    told
}

#[test]
fn money_moves_completely_or_not_at_all() {
    let seconds = std::env::var("ATTO_CHAOS_SECONDS").map_or(20, |s| s.parse().unwrap());
    let seed = std::env::var("ATTO_CHAOS_SEED").map_or(1, |s| s.parse().unwrap());
    let mut cluster = Cluster::new(&["acme"], 32);
    let accounts = |cluster: &Cluster| -> Vec<_> {
        (0..ACCOUNTS)
            .map(|key| Account::new(cluster, key))
            .collect()
    };
    accounts(&cluster).iter_mut().for_each(Account::open);
    let stop = AtomicBool::new(false);
    let owners: Vec<_> = (0..RIVALS).map(|_| accounts(&cluster)).collect();
    let ((faults, group), told) = thread::scope(|scope| {
        let stop = &stop;
        let threads: Vec<_> = (0..)
            .zip(owners)
            .map(|(name, accounts)| scope.spawn(move || trade(accounts, name, seed, stop)))
            .collect();
        let end = Stop(stop);
        let until = Instant::now() + Duration::from_secs(seconds);
        let faults = disturb(&mut cluster, &mut Random(seed), until);
        drop(end);
        let told: Vec<Told> = threads.into_iter().map(|t| t.join().unwrap()).collect();
        (faults, told)
    });

    // Everything works again. After this, no earlier owner can commit.
    let mut last = accounts(&cluster);
    for account in &mut last {
        account.stream.client.patience = Duration::from_secs(30);
        account.take().unwrap();
    }
    let seen = last
        .iter()
        .map(|one| one.stream.client.seen())
        .max()
        .unwrap();
    let mut first: Option<Vec<_>> = None;
    for id in group {
        assert!(cluster.running(id), "node {id} stopped");
        cluster.reaches(id, seen);
        let all: Vec<_> = (0..ACCOUNTS)
            .map(|key| {
                let client = cluster.client_of("acme", id);
                history(&mut Stream::new(client, stream("acme", key))).unwrap()
            })
            .collect();
        match &first {
            Some(first) => assert_eq!(*first, all, "node {id} has another history"),
            None => first = Some(all),
        }
    }
    let mut moved: BTreeMap<&str, Vec<i64>> = BTreeMap::new();
    let (histories, mut total) = (first.unwrap(), 0);
    for (key, history) in histories.iter().enumerate() {
        let mut balance = 0;
        for (operation, amount) in history {
            balance += amount;
            assert!(balance >= 0, "account {key} after {operation}");
            if !operation.starts_with("open-") {
                moved.entry(operation).or_default().push(*amount);
            }
        }
        total += balance;
    }
    assert_eq!(total, ACCOUNTS * START);
    for (operation, amounts) in &moved {
        assert!(
            amounts.len() == 2 && amounts[0] == -amounts[1],
            "{operation}: {amounts:?}"
        );
    }
    let sum = |pick: fn(&Told) -> usize| told.iter().map(pick).sum::<usize>();
    let acknowledged = sum(|t| t.acknowledged.values().filter(|moved| **moved).count());
    for (operation, was_moved) in told.iter().flat_map(|t| &t.acknowledged) {
        assert_eq!(
            moved.contains_key(&operation[..]),
            *was_moved,
            "{operation}"
        );
    }
    eprintln!(
        "{faults:?}; {} transfers, {acknowledged} acknowledged, {} unknown of which {} had moved, {} times replaced",
        moved.len(),
        sum(|t| t.unknown),
        sum(|t| t.found),
        sum(|t| t.replaced),
    );
    assert!(acknowledged > 0);
}

#[test]
fn answers_about_several_streams_reach_the_client() {
    let cluster = Cluster::new(&["acme", "other"], 1000);
    let (mut a, mut b) = (Account::new(&cluster, 1), Account::new(&cluster, 2));
    a.open();
    b.open();
    assert!(transfer(&mut a, &mut b, "one", 30).unwrap());
    assert!(!transfer(&mut a, &mut b, "much", 71).unwrap());
    assert_eq!((a.balance, b.balance), (70, 130));
    assert_eq!(history(&mut b.stream).unwrap().len(), 2);
    let seen = a.stream.client.seen();
    let mut late = cluster.client("acme");
    late.see(seen);
    late.see(0);
    assert_eq!(late.seen(), seen);

    // The same again, with what the owner knew then, in the other order.
    let part = |account: &Account, sum| {
        let event = [entry("one", sum)];
        (account.id.clone(), account.epoch, event)
    };
    let (to, from) = (part(&b, 30), part(&a, -30));
    let again = [&to, &from].map(|(stream, epoch, events)| Part {
        stream,
        epoch: *epoch,
        expected: 1,
        events,
        receipt: b"paid",
        outbox: &[],
    });
    let client = &mut a.stream.client;
    let done = client.append_all("one", b"one", &again).unwrap();
    assert!(matches!(&done, AllAppended::Replayed(r) if r[0].head == 2 && r[1].head == 2));
    let owners = [(&b.id, b.epoch), (&a.id, a.epoch)];
    let found = client.resolve_all("one", b"one", &owners).unwrap();
    assert_eq!(found.as_deref(), Some(done.receipts()));
    assert!(client
        .resolve_all("two", b"two", &owners)
        .unwrap()
        .is_none());
    // Only a new operation is `None`.
    let other = client.resolve_all("one", b"other", &owners);
    assert!(
        matches!(&other, Err(Error::Refused(JournalError::Part { part: 0, error })) if matches!(**error, JournalError::OperationConflict))
    );
    let old = [(&b.id, b.epoch), (&a.id, a.epoch - 1)];
    let old = client.resolve_all("two", b"two", &old);
    assert!(
        matches!(&old, Err(Error::Refused(JournalError::Part { part: 1, error })) if matches!(**error, JournalError::StaleEpoch { .. }))
    );
    let mut refused =
        |operation, parts: &[Part]| match client.append_all(operation, operation.as_bytes(), parts)
        {
            Err(Error::Refused(JournalError::Part { part, error })) => (part, *error),
            other => panic!("{other:?}"),
        };
    let conflict = refused("two", &again);
    assert!(matches!(
        conflict,
        (0, JournalError::SequenceConflict { head: 2 })
    ));
    let mut late = again;
    late[0].expected = 2;
    late[1].epoch -= 1;
    assert!(matches!(
        refused("two", &late),
        (1, JournalError::StaleEpoch { .. })
    ));
    // `one` belongs to both accounts.
    let alone = refused("one", &again[..1]);
    assert!(matches!(alone, (0, JournalError::OperationConflict)));

    // Another tenant's stream, and more than fits in one command.
    let foreign = stream("other", 1);
    late[1].stream = &foreign;
    let mixed = client.append_all("two", b"two", &late);
    assert!(matches!(mixed, Err(Error::Forbidden)), "{mixed:?}");
    late[1] = again[1];
    late[1].receipt = &[0; 4096];
    let long = client.append_all("two", b"two", &late);
    assert!(matches!(long, Err(Error::Refused(JournalError::Limit))));
    assert_eq!(history(&mut a.stream).unwrap().len(), 2);
}

#[test]
fn a_tenant_sees_which_of_its_streams_wait() {
    let cluster = Cluster::new(&["acme", "other"], 1000);
    assert_eq!(cluster.client("acme").waiting("acme", None, 9).unwrap(), []);
    let ids = [1, 2, 3].map(|key| support::stream("acme", key));
    let mut owners = [1, 2, 3].map(|key| {
        let mut stream = cluster.stream("acme", key);
        let (epoch, _) = stream.take().unwrap();
        let change = Append {
            epoch,
            expected: 0,
            operation: "t",
            request: b"r",
            events: &[],
            receipt: b"ok",
            outbox: &[],
        };
        stream.prepare(&change, b"home").unwrap();
        (stream, epoch)
    });
    // The client of the last change has seen all changes, so no node that is behind answers.
    let client = &mut owners[2].0.client;
    assert_eq!(client.waiting("acme", None, 9).unwrap(), ids);
    let found = client.waiting("acme", Some(&ids[0]), 1).unwrap();
    assert_eq!(found, ids[1..2]);
    let (stream, epoch) = &mut owners[1];
    let id = TransactionId::new("t", b"r");
    stream.cancel(*epoch, &id, b"no").unwrap();
    let found = stream.client.waiting("acme", None, 9).unwrap();
    assert_eq!(found, [ids[0].clone(), ids[2].clone()]);
    // Another tenant has its own list, and cannot ask for this one.
    let mut other = cluster.client("other");
    assert_eq!(other.waiting("other", None, 9).unwrap(), []);
    for (tenant, after) in [("acme", None), ("other", Some(&ids[0]))] {
        let refused = other.waiting(tenant, after, 9);
        assert!(matches!(refused, Err(Error::Forbidden)), "{refused:?}");
    }
}
