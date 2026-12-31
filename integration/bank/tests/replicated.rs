//! The same account, on a journal that five nodes keep in step through Raft.
#[path = "../../../raft/tests/support/mod.rs"]
mod support;

use atto_eventlog::{command, Append, Appended, Error as JournalError, Recorded};
use atto_eventlog_bank::{Account, Command::*, Error, Log, Reply};
use std::cell::RefCell;
use std::rc::Rc;
use support::{stream, Cluster};

#[derive(Clone)]
struct Shared(Rc<RefCell<Cluster>>);

impl Shared {
    fn new() -> Self {
        // Compact early, so that Raft forgets the events long before the end.
        Self(Rc::new(RefCell::new(Cluster::new(8))))
    }
    fn settle(&self) {
        for _ in 0..30 {
            self.0.borrow_mut().tick_all();
        }
    }
}

fn refusal(text: &str) -> JournalError {
    let digits: String = text.chars().filter(char::is_ascii_digit).collect();
    match text {
        t if t.contains("StaleEpoch") => JournalError::StaleEpoch {
            current: digits.parse().unwrap(),
        },
        t if t.contains("OperationConflict") => JournalError::OperationConflict,
        t => panic!("{t}"),
    }
}

impl Log for Shared {
    fn take(&mut self) -> Result<(i64, i64), JournalError> {
        let mut c = self.0.borrow_mut();
        let epoch = c.acquire(&stream(7));
        let leader = c.leader();
        let (mut head, replica) = (0, c.node(leader).replica());
        while let Some(last) = replica.read(&stream(7), head, 256)?.last() {
            head = last.sequence;
        }
        Ok((epoch, head))
    }
    fn read(&mut self, after: i64, limit: u32) -> Result<Vec<Recorded>, JournalError> {
        let mut c = self.0.borrow_mut();
        let leader = c.leader();
        c.node(leader).replica().read(&stream(7), after, limit)
    }
    fn append(&mut self, a: Append<'_>) -> Result<Appended, JournalError> {
        let mut c = self.0.borrow_mut();
        let outcome = c.commit(command::append(&stream(7), &a)?);
        if outcome.starts_with("Refused") {
            return Err(refusal(&outcome));
        }
        let leader = c.leader();
        let replica = c.node(leader).replica();
        let receipt = replica.receipt(&stream(7), a.epoch, a.operation, a.request)?;
        let receipt = receipt.expect("committed");
        Ok(match outcome.contains("Committed") {
            true => Appended::Committed(receipt),
            false => Appended::Replayed(receipt),
        })
    }
}

#[test]
fn the_account_survives_crashes_compaction_and_two_lost_nodes() {
    let shared = Shared::new();
    let mut first = Account::activate(shared.clone()).unwrap();
    first.handle("open", Deposit(1000)).unwrap();
    // Node 5 misses most of the history.
    let away = 5;
    shared.0.borrow_mut().crash(away);
    for n in 1..=40 {
        first.handle(&format!("fee{n}"), Withdraw(10)).unwrap();
    }
    // The rent is committed. Its owner's node stops before anyone is told.
    let paid = first.handle("rent", Withdraw(100)).unwrap();
    let old_leader = shared.0.borrow_mut().leader();
    shared.0.borrow_mut().crash(old_leader);

    let mut second = Account::activate(shared.clone()).unwrap();
    assert_eq!((second.balance(), second.head()), (500, 42));
    // The caller asks again: the same answer, and nothing is paid twice.
    let again = second.handle("rent", Withdraw(100)).unwrap();
    assert_eq!(again, paid);
    assert_eq!(
        paid,
        Reply {
            accepted: true,
            balance: 500
        }
    );
    assert_eq!((second.balance(), second.head()), (500, 42));
    // The first owner still believes it may spend.
    assert_eq!(first.balance(), 500);
    let late = first.handle("late", Withdraw(400));
    assert!(matches!(
        late,
        Err(Error::Journal(JournalError::StaleEpoch { .. }))
    ));

    // Everyone returns, catches up, and restarts from disk alone.
    shared.0.borrow_mut().start(old_leader);
    shared.0.borrow_mut().start(away);
    shared.settle();
    assert!(shared.0.borrow().installs > 0);
    for id in 1..=5 {
        let mut c = shared.0.borrow_mut();
        c.crash(id);
        c.start(id);
        // Raft has dropped the entries. The events are all still here.
        assert!(c.node(id).compacted() > 30, "node {id}");
        assert_eq!(c.payload_count(id, &stream(7)), 42, "node {id}");
    }
    // Only the node that was away and two others remain.
    for id in (1..=4).filter(|id| *id != old_leader).take(2) {
        shared.0.borrow_mut().crash(id);
    }
    let mut third = Account::activate(shared.clone()).unwrap();
    assert_eq!((third.balance(), third.head()), (500, 42));
    let food = third.handle("food", Withdraw(500)).unwrap();
    assert_eq!(
        food,
        Reply {
            accepted: true,
            balance: 0
        }
    );
    assert!(!third.handle("more", Withdraw(1)).unwrap().accepted);
}
