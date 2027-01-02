//! Money moves between journals that share nothing, and never half.
mod support;
use atto_eventlog::*;
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use support::{append, event, stream};

fn journals<const N: usize>() -> (tempfile::TempDir, [PathBuf; N], [Journal; N]) {
    let dir = tempfile::tempdir().unwrap();
    let paths = std::array::from_fn(|n| dir.path().join(format!("{n}.db")));
    let journals = std::array::from_fn(|n| Journal::open(&paths[n]).unwrap());
    (dir, paths, journals)
}

fn raw(path: &Path, sql: &str) -> rusqlite::Result<()> {
    rusqlite::Connection::open(path).unwrap().execute_batch(sql)
}

fn moved(amount: i64, operation: &str) -> Vec<Event> {
    vec![event(
        &[&amount.to_be_bytes(), operation.as_bytes()].concat(),
    )]
}

fn changes(j: &mut Journal, s: &StreamId) -> Vec<(i64, String)> {
    let mut all = Vec::new();
    loop {
        let page = j.read(s, all.len() as i64, MAX_PAGE).unwrap();
        if page.is_empty() {
            return all;
        }
        all.extend(page.into_iter().map(|one| {
            let (amount, name) = one.event.payload.split_at(8);
            let amount = i64::from_be_bytes(amount.try_into().unwrap());
            (amount, String::from_utf8(name.to_vec()).unwrap())
        }));
    }
}

fn balance(j: &mut Journal, s: &StreamId) -> i64 {
    changes(j, s).iter().map(|(amount, _)| amount).sum()
}

fn id(name: &str) -> TransactionId {
    TransactionId::new(name, name.as_bytes())
}

use Decision::{Cancelled, Committed};
use Preparation::{Decided, Waiting};

#[test]
fn a_change_is_invisible_until_the_home_commits() {
    let (_dir, paths, [mut home, mut other]) = journals();
    let (a, b) = (stream(1), stream(2));
    home.fence(&a, 1).unwrap();
    other.fence(&b, 1).unwrap();
    let (out, into) = (moved(-5, "t"), moved(5, "t"));
    let mail = [b"you got 5".to_vec()];
    let mut change = append(1, 0, "t", &into);
    (change.outbox, change.receipt) = (&mail, b"ok");

    assert_eq!(other.prepare(&b, &change, b"bank 1").unwrap(), Waiting);
    assert_eq!(other.prepare(&b, &change, b"bank 1").unwrap(), Waiting);
    assert!(other.read(&b, 0, 9).unwrap().is_empty());
    assert!(other.pending(&b, 1, 9).unwrap().is_empty());
    assert_eq!(home.decision(&a, &id("t")).unwrap(), None);

    home.append(&a, append(1, 0, "t", &out)).unwrap();
    // The coordinator is gone. A new owner finds all it needs.
    drop(other);
    let mut other = Journal::open(&paths[1]).unwrap();
    assert_eq!(other.fence(&b, 2).unwrap(), 0);
    let waits = other.in_doubt(&b).unwrap().unwrap();
    assert_eq!((&waits.id, &waits.home[..]), (&id("t"), &b"bank 1"[..]));
    let (decision, _) = home.decision(&a, &waits.id).unwrap().unwrap();
    assert_eq!(decision, Committed);
    let receipt = other.commit_prepared(&b, 2, &waits.id).unwrap();
    assert_eq!(
        (receipt.head, receipt.events, &receipt.reply[..]),
        (1, 1, &b"ok"[..])
    );
    let written = other.read(&b, 0, 9).unwrap();
    assert_eq!((written[0].epoch, &written[0].event), (2, &into[0]));
    assert_eq!(other.pending(&b, 2, 9).unwrap()[0].payload, mail[0]);
    assert_eq!(other.in_doubt(&b).unwrap(), None);

    // Everything again changes nothing.
    assert_eq!(other.commit_prepared(&b, 2, &waits.id).unwrap(), receipt);
    change.epoch = 2;
    let again = other.prepare(&b, &change, b"bank 1").unwrap();
    assert_eq!(again, Decided(Committed, receipt.clone()));
    let found = other.resolve(&b, 2, "t", b"t").unwrap();
    assert_eq!(found, Some(receipt));
    assert_eq!(other.read(&b, 0, 9).unwrap().len(), 1);
    other
        .append(&b, append(2, 1, "next", &moved(1, "next")))
        .unwrap();
}

#[test]
fn the_first_decision_holds_for_good() {
    let (_dir, _, [mut home, mut other]) = journals();
    let (a, b) = (stream(1), stream(2));
    home.fence(&a, 1).unwrap();
    other.fence(&b, 1).unwrap();
    let change = |name| append(1, 0, name, &[]);
    other.prepare(&b, &change("no"), b"").unwrap();
    let no = home.cancel(&a, 1, &id("no"), b"too late").unwrap();
    assert_eq!(
        (no.head, no.events, &no.reply[..]),
        (0, 0, &b"too late"[..])
    );
    // Too late for both, and a repeat gives the first answer.
    let late = home.append(&a, append(1, 0, "no", &moved(-5, "no")));
    assert!(matches!(late, Err(Error::OperationConflict)), "{late:?}");
    assert_eq!(home.cancel(&a, 1, &id("no"), b"again").unwrap(), no);
    let found = home.decision(&a, &id("no")).unwrap();
    assert_eq!(found, Some((Cancelled, no)));

    let dropped = other.cancel(&b, 1, &id("no"), b"no").unwrap();
    assert_eq!(other.in_doubt(&b).unwrap(), None);
    // A prepare that was still on its way does not block the stream.
    let late = other.prepare(&b, &change("no"), b"").unwrap();
    assert_eq!(late, Decided(Cancelled, dropped));
    let late = other.commit_prepared(&b, 1, &id("no"));
    assert!(matches!(late, Err(Error::OperationConflict)));
    other.cancel(&b, 1, &id("never came"), b"no").unwrap();
    let late = other.prepare(&b, &change("never came"), b"").unwrap();
    assert!(matches!(late, Decided(Cancelled, _)));
    assert_eq!(other.in_doubt(&b).unwrap(), None);

    home.append(&a, append(1, 0, "yes", &moved(-5, "yes")))
        .unwrap();
    let late = home.cancel(&a, 1, &id("yes"), b"no");
    assert!(matches!(late, Err(Error::OperationConflict)));
    let (found, _) = home.decision(&a, &id("yes")).unwrap().unwrap();
    assert_eq!(found, Committed);
    other.prepare(&b, &change("yes"), b"").unwrap();
    other.commit_prepared(&b, 1, &id("yes")).unwrap();
    let late = other.cancel(&b, 1, &id("yes"), b"no");
    assert!(matches!(late, Err(Error::OperationConflict)));

    // Another request with the same ID is never an answer.
    let wrong = TransactionId::new("yes", b"another request");
    let conflict = |found: Result<()>| assert!(matches!(found, Err(Error::OperationConflict)));
    conflict(home.decision(&a, &wrong).map(drop));
    conflict(other.commit_prepared(&b, 1, &wrong).map(drop));
    conflict(other.cancel(&b, 1, &wrong, b"").map(drop));
    let nobody = home.decision(&stream(9), &id("yes"));
    assert!(matches!(nobody, Err(Error::UnknownStream)));
}

#[test]
fn a_waiting_stream_takes_no_other_change() {
    let (_dir, path, [mut j]) = journals();
    let (a, b) = (stream(1), stream(2));
    j.fence(&a, 1).unwrap();
    j.fence(&b, 1).unwrap();
    let (one, two) = (moved(1, "one"), moved(1, "two"));
    j.append(&a, append(1, 0, "old", &one)).unwrap();
    let change = append(1, 1, "one", &one);

    let refused = |found: Result<Preparation>| found.unwrap_err();
    let mut wrong = change;
    wrong.epoch = 2;
    let stale = refused(j.prepare(&a, &wrong, b""));
    assert!(matches!(stale, Error::StaleEpoch { current: 1 }));
    (wrong.epoch, wrong.expected) = (1, 0);
    let behind = refused(j.prepare(&a, &wrong, b""));
    assert!(matches!(behind, Error::SequenceConflict { head: 1 }));
    let used = refused(j.prepare(&a, &append(1, 1, "old", &[]), &[0; MAX_ITEM + 1]));
    assert!(matches!(used, Error::Limit));
    let missing = j.commit_prepared(&a, 1, &id("one"));
    assert!(matches!(missing, Err(Error::NotPrepared)));
    assert_eq!(j.in_doubt(&a).unwrap(), None);

    assert_eq!(j.prepare(&a, &change, b"").unwrap(), Waiting);
    wrong = change;
    wrong.request = b"another request";
    let conflict = refused(j.prepare(&a, &wrong, b""));
    assert!(matches!(conflict, Error::OperationConflict));
    let other = refused(j.prepare(&a, &append(1, 1, "two", &two), b""));
    assert!(matches!(other, Error::Reserved));
    let missing = j.commit_prepared(&a, 1, &id("two"));
    assert!(matches!(missing, Err(Error::NotPrepared)));
    for events in [&two[..], &[]] {
        let other = j.append(&a, append(1, 1, "two", events));
        assert!(matches!(other, Err(Error::Reserved)));
    }
    let part = |stream, expected| Part {
        stream,
        epoch: 1,
        expected,
        events: &two,
        receipt: b"",
        outbox: &[],
    };
    let both = j.append_all("two", b"two", &[part(&b, 0), part(&a, 1)]);
    assert!(
        matches!(&both, Err(Error::Part { part: 1, error }) if matches!(**error, Error::Reserved))
    );
    assert!(changes(&mut j, &b).is_empty());
    // Not even from a program that does not know of this.
    let forced = raw(&path[0], "UPDATE streams SET head=head+1");
    assert!(forced.unwrap_err().to_string().contains("waits"));

    // A repeat of an old command, a snapshot and a new owner are fine, and the other
    // transaction can still be cancelled.
    let old = j.append(&a, append(1, 0, "old", &one)).unwrap();
    assert!(matches!(old, Appended::Replayed(_)));
    let snapshot = Snapshot {
        sequence: 1,
        epoch: 1,
        schema: 1,
        state: vec![],
    };
    j.save_snapshot(&a, &snapshot).unwrap();
    j.cancel(&a, 1, &id("two"), b"busy").unwrap();
    assert_eq!(j.fence(&a, 2).unwrap(), 1);
    let stale = j.commit_prepared(&a, 1, &id("one"));
    assert!(matches!(stale, Err(Error::StaleEpoch { current: 2 })));
    let stale = j.cancel(&a, 1, &id("one"), b"");
    assert!(matches!(stale, Err(Error::StaleEpoch { current: 2 })));
    j.commit_prepared(&a, 2, &id("one")).unwrap();
    assert_eq!(balance(&mut j, &a), 2);
}

#[test]
fn a_damaged_promise_is_noticed() {
    for damage in [
        "change=x'0000000000000000000000000000'",
        "expected=expected+1",
        "home=x'01'",
        "operation='other'",
        "request=zeroblob(32)",
        "stream=(SELECT id FROM streams WHERE head=7)",
    ] {
        let (_dir, paths, [mut j]) = journals();
        let (a, b) = (stream(1), stream(2));
        j.fence(&a, 1).unwrap();
        j.fence(&b, 1).unwrap();
        raw(
            &paths[0],
            "UPDATE streams SET head=7 WHERE id=(SELECT max(id) FROM streams)",
        )
        .unwrap();
        let change = moved(5, "t");
        j.prepare(&a, &append(1, 0, "t", &change), b"").unwrap();
        raw(&paths[0], &format!("UPDATE prepared SET {damage}")).unwrap();
        let at = if damage.starts_with("stream") { &b } else { &a };
        let found = j.in_doubt(at);
        assert!(
            matches!(found, Err(Error::CorruptHistory { .. })),
            "{damage}"
        );
        let kept = j.commit_prepared(at, 1, &id("t"));
        assert!(
            matches!(kept, Err(Error::CorruptHistory { .. })),
            "{damage}"
        );
    }
}

#[test]
fn two_transfers_in_opposite_directions_do_not_wait_for_each_other() {
    let (_dir, _, [mut one, mut two]) = journals();
    let (a, b) = (stream(1), stream(2));
    one.fence(&a, 1).unwrap();
    two.fence(&b, 1).unwrap();
    two.prepare(&b, &append(1, 0, "a to b", &moved(1, "a to b")), b"a")
        .unwrap();
    one.prepare(&a, &append(1, 0, "b to a", &moved(1, "b to a")), b"b")
        .unwrap();
    let blocked = one.append(&a, append(1, 0, "a to b", &moved(-1, "a to b")));
    assert!(matches!(blocked, Err(Error::Reserved)));
    // So this one gives up, and the other can go on.
    one.cancel(&a, 1, &id("a to b"), b"busy").unwrap();
    two.cancel(&b, 1, &id("a to b"), b"busy").unwrap();
    two.append(&b, append(1, 0, "b to a", &moved(-1, "b to a")))
        .unwrap();
    one.commit_prepared(&a, 1, &id("b to a")).unwrap();
    assert_eq!((balance(&mut one, &a), balance(&mut two, &b)), (1, -1));
}

struct Lcg(u64);

impl Lcg {
    fn pick(&mut self, limit: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (self.0 >> 33) % limit
    }
}

/// Accounts 0.. are in different journals, one each.
struct Bank {
    journals: Vec<Journal>,
    accounts: Vec<StreamId>,
    epochs: Vec<i64>,
}

impl Bank {
    fn open(paths: &[PathBuf]) -> Self {
        Self {
            journals: paths.iter().map(|p| Journal::open(p).unwrap()).collect(),
            accounts: (0..paths.len() as i64).map(stream).collect(),
            epochs: vec![0; paths.len()],
        }
    }
    /// A new owner for one account.
    fn take(&mut self, n: usize, epoch: i64) {
        self.journals[n].fence(&self.accounts[n], epoch).unwrap();
        self.epochs[n] = epoch;
    }
    fn balance(&mut self, n: usize) -> i64 {
        balance(&mut self.journals[n], &self.accounts[n])
    }
    /// What an account does with its part: a promise, or the decision if it is the home.
    fn change(&mut self, n: usize, name: &str, amount: i64, home: Option<usize>) -> Result<()> {
        let (j, account) = (&mut self.journals[n], &self.accounts[n]);
        let events = moved(amount, name);
        let change = append(
            self.epochs[n],
            changes(j, account).len() as i64,
            name,
            &events,
        );
        match home {
            Some(home) => j.prepare(account, &change, &[home as u8]).map(drop),
            None => j.append(account, change).map(drop),
        }
    }
    fn cancel(&mut self, n: usize, name: &str) -> Result<Receipt> {
        self.journals[n].cancel(&self.accounts[n], self.epochs[n], &id(name), b"no")
    }
    fn follow(&mut self, n: usize, name: &str, decision: Decision) {
        let (j, account) = (&mut self.journals[n], &self.accounts[n]);
        match decision {
            Committed => j.commit_prepared(account, self.epochs[n], &id(name)),
            Cancelled => j.cancel(account, self.epochs[n], &id(name), b"no"),
        }
        .unwrap();
    }
    fn decision(&mut self, home: usize, name: &str) -> Option<Decision> {
        let found = self.journals[home].decision(&self.accounts[home], &id(name));
        found.unwrap().map(|(decision, _)| decision)
    }
    /// What the owner of a waiting account does when it hears nothing.
    fn recover(&mut self, n: usize) -> Option<Decision> {
        let waits = self.journals[n].in_doubt(&self.accounts[n]).unwrap()?;
        let (home, name) = (waits.home[0] as usize, &waits.id.operation[..]);
        if self.decision(home, name).is_none() {
            self.cancel(home, name).unwrap();
        }
        let decision = self.decision(home, name).unwrap();
        self.follow(n, name, decision);
        Some(decision)
    }
    /// All or nothing everywhere, no debts, and no money lost. How many were done.
    fn check(&mut self, parts: impl Fn(&str) -> usize) -> usize {
        let mut seen: BTreeMap<String, Vec<i64>> = BTreeMap::new();
        for n in 0..self.accounts.len() {
            let mut sum = 0;
            for (amount, name) in changes(&mut self.journals[n], &self.accounts[n]) {
                sum += amount;
                assert!(sum >= 0, "account {n} after {name}");
                seen.entry(name).or_default().push(amount);
            }
            let waits = self.journals[n].in_doubt(&self.accounts[n]).unwrap();
            assert_eq!(waits, None);
        }
        for (name, amounts) in &seen {
            if !name.starts_with("open") {
                assert_eq!(amounts.len(), parts(name), "{name} is there in part");
                assert_eq!(amounts.iter().sum::<i64>(), 0, "{name}");
            }
        }
        seen.len()
    }
}

/// Transactions overlap in any order, their programs vanish at any step, messages come
/// twice or late, and owners that wait ask the home, even while the program still works.
#[test]
fn any_order_of_steps_ends_the_same_everywhere() {
    #[derive(Clone)]
    struct Work {
        name: String,
        /// The home first.
        parts: Vec<(usize, i64)>,
        step: usize,
        decision: Option<Decision>,
    }
    let mut reached = BTreeMap::new();
    for seed in 1..=6 {
        let (_dir, paths, _) = journals::<4>();
        let mut bank = Bank::open(&paths);
        let mut random = Lcg(seed);
        for n in 0..4 {
            bank.take(n, 1);
            bank.change(n, &format!("open{n}"), 50, None).unwrap();
        }
        let (mut works, mut all): (Vec<Work>, Vec<Work>) = (vec![], vec![]);
        let mut count = |what| *reached.entry(what).or_insert(0) += 1;
        for turn in 0..160 {
            if works.len() < 3 {
                let mut free = vec![0, 1, 2, 3];
                let size = 2 + random.pick(2) as usize;
                let which: Vec<usize> = (0..size)
                    .map(|_| free.swap_remove(random.pick(free.len() as u64) as usize))
                    .collect();
                let sum = 1 + random.pick(30) as i64;
                let mut amounts = vec![-sum, sum];
                if size == 3 {
                    amounts = vec![sum, -sum - 1, 1];
                }
                works.push(Work {
                    name: format!("t{turn}"),
                    parts: which.into_iter().zip(amounts).collect(),
                    step: 1,
                    decision: None,
                });
                all.push(works[works.len() - 1].clone());
            }
            match random.pick(12) {
                0 => {
                    let n = random.pick(4) as usize;
                    bank.journals[n] = Journal::open(&paths[n]).unwrap();
                    bank.take(n, bank.epochs[n] + 1);
                    count("new owner");
                }
                1 | 2 => match bank.recover(random.pick(4) as usize) {
                    Some(Committed) => count("found a commit"),
                    Some(Cancelled) => count("found a cancel"),
                    None => {}
                },
                3 => {
                    works.swap_remove(random.pick(works.len() as u64) as usize);
                    count("vanished");
                }
                4 => {
                    // An old message comes again. It may only repeat what was decided.
                    let old = &all[random.pick(all.len() as u64) as usize];
                    let (n, amount) = old.parts[1];
                    if bank.decision(old.parts[0].0, &old.name).is_some() {
                        let waits = bank.journals[n].in_doubt(&bank.accounts[n]).unwrap();
                        let _ = bank.change(n, &old.name, amount, Some(old.parts[0].0));
                        let now = bank.journals[n].in_doubt(&bank.accounts[n]).unwrap();
                        if waits == now {
                            count("an old message");
                        }
                    }
                }
                _ => {
                    let at = random.pick(works.len() as u64) as usize;
                    let work = &mut works[at];
                    let ((home, own), name) = (work.parts[0], work.name.clone());
                    if let Some(decision) = work.decision {
                        // The home and those that were never asked need nothing more.
                        work.step -= 1;
                        if work.step > 0 {
                            bank.follow(work.parts[work.step].0, &name, decision);
                        } else {
                            works.swap_remove(at);
                            count("done");
                        }
                        continue;
                    }
                    let mut good = true;
                    if let Some((n, amount)) = work.parts.get(work.step).copied() {
                        good = bank.balance(n) + amount >= 0
                            && bank.change(n, &name, amount, Some(home)).is_ok();
                        work.step += 1;
                    } else if bank.balance(home) + own >= 0
                        && bank.change(home, &name, own, None).is_ok()
                    {
                        count("committed");
                        work.decision = Some(Committed);
                    } else {
                        good = false;
                    }
                    if !good {
                        // Somebody may have cancelled it already, but nobody else commits.
                        bank.cancel(home, &name).unwrap();
                        count("cancelled");
                        work.decision = Some(Cancelled);
                    }
                }
            }
        }
        for n in 0..4 {
            bank.recover(n);
        }
        let parts = |name: &str| all.iter().find(|w| w.name == name).unwrap().parts.len();
        bank.check(parts);
        assert_eq!((0..4).map(|n| bank.balance(n)).sum::<i64>(), 200);
        for work in &all {
            let home = work.parts[0].0;
            let there = changes(&mut bank.journals[home], &bank.accounts[home]);
            let there = there.iter().any(|(_, name)| *name == work.name);
            let decision = bank.decision(home, &work.name);
            assert_eq!(there, decision == Some(Committed), "{}", work.name);
        }
    }
    println!("{reached:?}");
    for what in [
        "new owner",
        "found a commit",
        "found a cancel",
        "vanished",
        "an old message",
        "done",
        "committed",
        "cancelled",
    ] {
        assert!(reached.contains_key(what), "never reached: {what}");
    }
}

/// What a waiting account's owner knows while it asks for the decision.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Asks {
    No,
    /// It read that there was none. That can be old by now.
    HeardNothing,
    Heard(Option<Decision>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    /// The next step of the program that moves the money.
    Program,
    /// The next step of a waiting account's owner.
    Owner(usize),
    /// A `prepare` arrives once more.
    Late(usize),
}

/// One transfer from account 0 to 1 and 2, all in different files.
struct Run {
    bank: Bank,
    enough: bool,
    /// Whether account 2 promises to take the money.
    agrees: bool,
    at: usize,
    decision: Option<Decision>,
    asks: [Asks; 3],
}

const SUM: i64 = 10;

impl Run {
    fn start(paths: &[PathBuf], enough: bool, agrees: bool) -> Self {
        let mut bank = Bank::open(paths);
        for n in 0..3 {
            bank.take(n, 1);
            let open = if n == 0 && !enough { 1 } else { 2 * SUM };
            bank.change(n, "open", open, None).unwrap();
        }
        Self {
            bank,
            enough,
            agrees,
            at: 0,
            decision: None,
            asks: [Asks::No; 3],
        }
    }

    fn take(&mut self, step: Step) {
        let bank = &mut self.bank;
        match step {
            Step::Program => {
                self.at += 1;
                match self.at {
                    2 if !self.agrees => {}
                    n @ (1 | 2) => {
                        let _ = bank.change(n, "t", SUM, Some(0));
                    }
                    3 => {
                        let promised = (1..3).all(|n| {
                            let waits = bank.journals[n].in_doubt(&bank.accounts[n]).unwrap();
                            waits.is_some()
                        });
                        let paid =
                            self.enough && promised && bank.change(0, "t", -2 * SUM, None).is_ok();
                        if !paid {
                            bank.cancel(0, "t").unwrap();
                        }
                        self.decision = Some(if paid { Committed } else { Cancelled });
                    }
                    n => bank.follow(n - 3, "t", self.decision.unwrap()),
                }
            }
            Step::Owner(n) => {
                self.asks[n] = match self.asks[n] {
                    Asks::No => match bank.decision(0, "t") {
                        None => Asks::HeardNothing,
                        found => Asks::Heard(found),
                    },
                    Asks::HeardNothing => {
                        // Either this is the decision, or there is one.
                        let _ = bank.cancel(0, "t");
                        Asks::Heard(bank.decision(0, "t"))
                    }
                    Asks::Heard(found) => {
                        bank.follow(n, "t", found.unwrap());
                        Asks::No
                    }
                }
            }
            Step::Late(n) => {
                let _ = bank.change(n, "t", SUM, Some(0));
            }
        }
    }

    fn waits(&mut self, n: usize) -> bool {
        let found = self.bank.journals[n].in_doubt(&self.bank.accounts[n]);
        found.unwrap().is_some()
    }

    fn next(&mut self) -> Vec<Step> {
        let mut steps = vec![];
        if self.at < 5 {
            steps.push(Step::Program);
        }
        for n in 1..3 {
            if self.waits(n) || self.asks[n] != Asks::No {
                steps.push(Step::Owner(n));
            }
            if self.at >= n && (n == 1 || self.agrees) {
                steps.push(Step::Late(n));
            }
        }
        steps
    }

    /// Everything that matters for what can happen from here.
    fn state(&mut self) -> String {
        let accounts: Vec<_> = (0..3)
            .map(|n| {
                (
                    self.waits(n),
                    self.bank.balance(n),
                    self.bank.decision(n, "t"),
                )
            })
            .collect();
        format!(
            "{} {:?} {:?} {accounts:?}",
            self.at, self.decision, self.asks
        )
    }
}

/// Every order of steps, and after each of them everybody is gone. The next owners must
/// always find one answer for all three accounts.
#[test]
fn every_step_of_a_payment_can_be_the_last_one() {
    every_step(true, true);
}

#[test]
fn every_step_of_a_refused_payment_can_be_the_last_one() {
    every_step(false, true);
}

#[test]
fn every_step_with_a_receiver_that_refuses_can_be_the_last_one() {
    every_step(true, false);
}

fn every_step(enough: bool, agrees: bool) {
    let dir = tempfile::tempdir().unwrap();
    let mut counted = 0;
    let mut files = || {
        counted += 1;
        let paths: Vec<_> = (0..3)
            .map(|n| dir.path().join(format!("{counted}-{n}.db")))
            .collect();
        paths
    };
    let (mut seen, mut ends) = (std::collections::BTreeSet::new(), BTreeMap::new());
    let mut open = vec![vec![]];
    while let Some(path) = open.pop() {
        let paths = files();
        let mut run = Run::start(&paths, enough, agrees);
        path.iter().for_each(|step| run.take(*step));
        if seen.insert(run.state()) {
            for step in run.next() {
                open.push([&path[..], &[step]].concat());
            }
            let already = run.bank.decision(0, "t");
            drop(run);
            let mut bank = Bank::open(&paths);
            (0..3).for_each(|n| bank.take(n, 2));
            for n in [1 + path.len() % 2, 2 - path.len() % 2] {
                bank.recover(n);
            }
            let end = bank.decision(0, "t");
            assert!(already.is_none() || end == already, "{path:?}");
            let after: Vec<_> = (0..3).map(|n| bank.balance(n)).collect();
            let moved = end == Some(Committed);
            let before = if enough { 2 * SUM } else { 1 };
            let expected = match moved {
                true => [before - 2 * SUM, 3 * SUM, 3 * SUM],
                false => [before, 2 * SUM, 2 * SUM],
            };
            assert_eq!(after, expected, "{path:?}");
            for n in 1..3 {
                let waits = bank.journals[n].in_doubt(&bank.accounts[n]).unwrap();
                assert_eq!(waits, None, "{path:?}");
                let own = bank.decision(n, "t");
                assert!(own.is_none() || own == end, "{path:?}");
            }
            *ends.entry(format!("{end:?}")).or_insert(0) += 1;
        }
        paths.iter().for_each(|path| {
            for end in ["", "-wal", "-shm"] {
                let _ = std::fs::remove_file(format!("{}{end}", path.display()));
            }
        });
    }
    println!(
        "enough money: {enough}, all agree: {agrees}, {} states, {ends:?}",
        seen.len()
    );
    assert_eq!(ends.contains_key("Some(Committed)"), enough && agrees);
    assert!(ends.contains_key("Some(Cancelled)"));
}

const DIR: &str = "ATTO_EVENTLOG_PREPARED_DIR";
const EPOCH: &str = "ATTO_EVENTLOG_PREPARED_EPOCH";

fn files(dir: &Path) -> Vec<PathBuf> {
    (0..3).map(|n| dir.join(format!("{n}.db"))).collect()
}

/// Not a test by itself: the next one runs it as a process, and kills it.
#[test]
fn transferring_process() {
    let Ok(dir) = std::env::var(DIR) else { return };
    let epoch: i64 = std::env::var(EPOCH).unwrap().parse().unwrap();
    let mut bank = Bank::open(&files(dir.as_ref()));
    (0..3).for_each(|n| bank.take(n, epoch));
    for n in 0..3 {
        if let Some(decision) = bank.recover(n) {
            println!("FOUND {decision:?} .");
        }
        if epoch == 1 {
            bank.change(n, &format!("open{n}"), 1000, None).unwrap();
        }
    }
    let mut random = Lcg(epoch as u64);
    for next in 0..u32::MAX {
        let (name, sum) = (format!("{epoch}-{next}"), 1 + random.pick(300) as i64);
        let home = random.pick(3) as usize;
        let to = (home + 1 + random.pick(2) as usize) % 3;
        bank.change(to, &name, sum, Some(home)).unwrap();
        let decision = match bank.balance(home) >= sum {
            true => bank.change(home, &name, -sum, None).map(|()| Committed),
            false => bank.cancel(home, &name).map(|_| Cancelled),
        }
        .unwrap();
        println!("ACK {name} {home} {decision:?} .");
        bank.follow(to, &name, decision);
    }
}

#[test]
fn a_killed_process_leaves_nothing_half_done() {
    let dir = tempfile::tempdir().unwrap();
    let mut random = Lcg(std::process::id() as u64);
    let (mut told, mut found) = (vec![], BTreeMap::new());
    let rounds = 20;
    for epoch in 1..=rounds {
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["transferring_process", "--exact", "--nocapture"])
            .env(DIR, dir.path())
            .env(EPOCH, epoch.to_string())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        let mut note = |line: String| {
            let Some(line) = line.strip_suffix(" .") else {
                return 0;
            };
            if let Some((_, what)) = line.split_once("FOUND ") {
                *found.entry(what.to_string()).or_insert(0) += 1;
            }
            let Some((_, rest)) = line.split_once("ACK ") else {
                return 0;
            };
            let words: Vec<_> = rest.split(' ').map(String::from).collect();
            told.push((
                words[0].clone(),
                words[1].parse::<usize>().unwrap(),
                words[2].clone(),
            ));
            1
        };
        let (mut seen, wanted) = (0, 1 + random.pick(6));
        while seen < wanted {
            seen += note(lines.next().unwrap().unwrap());
        }
        std::thread::sleep(std::time::Duration::from_micros(random.pick(30_000)));
        child.kill().unwrap();
        assert!(!child.wait().unwrap().success());
        lines.map_while(|l| l.ok()).for_each(|line| {
            note(line);
        });
    }
    let mut bank = Bank::open(&files(dir.path()));
    (0..3).for_each(|n| bank.take(n, rounds + 1));
    for n in 0..3 {
        bank.recover(n);
    }
    let done = bank.check(|_| 2) - 3;
    assert_eq!((0..3).map(|n| bank.balance(n)).sum::<i64>(), 3000);
    for (name, home, decision) in &told {
        let now = bank.decision(*home, name);
        assert_eq!(format!("{:?}", now.unwrap()), *decision, "{name}");
    }
    println!(
        "{rounds} kills, {} decisions told, {done} transfers, found when starting again: {found:?}",
        told.len()
    );
}

#[test]
fn streams_that_wait_are_listed_for_their_tenant() {
    let (_dir, _, [mut journal, _]) = journals();
    // The names are chosen so that one tenant is the beginning of another.
    let of = |tenant: &str, key| {
        StreamId::new(tenant, "bank", "account", atto_eventlog::Key::Int(key)).unwrap()
    };
    let (mine, others) = (
        [1, 2, 3, 4, 5].map(|key| of("ten", key)),
        ["te", "tem", "tenant", "teo", "z"].map(|tenant| of(tenant, 1)),
    );
    assert_eq!(journal.waiting("ten", None, 9).unwrap(), []);
    for stream in mine.iter().chain(&others) {
        journal.fence(stream, 1).unwrap();
        journal
            .prepare(stream, &append(1, 0, "t", &[]), b"home")
            .unwrap();
    }
    assert_eq!(journal.waiting("ten", None, 9).unwrap(), mine);
    assert_eq!(journal.waiting("ten", None, 2).unwrap(), mine[..2]);
    assert_eq!(
        journal.waiting("ten", Some(&mine[1]), 2).unwrap(),
        mine[2..4]
    );
    assert_eq!(journal.waiting("ten", Some(&mine[4]), 2).unwrap(), []);
    for other in &others {
        let found = journal.waiting(other.tenant(), None, 9).unwrap();
        assert_eq!(found, std::slice::from_ref(other));
    }
    assert_eq!(journal.waiting("nobody", None, 9).unwrap(), []);
    journal.cancel(&mine[0], 1, &id("t"), b"no").unwrap();
    journal.commit_prepared(&mine[2], 1, &id("t")).unwrap();
    let left = [mine[1].clone(), mine[3].clone(), mine[4].clone()];
    assert_eq!(journal.waiting("ten", None, 9).unwrap(), left);
}
