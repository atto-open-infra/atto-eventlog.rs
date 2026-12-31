//! The account's owner dies after commit and before its reply.
use atto_eventlog::{Error as JournalError, Event, Journal, Key, StreamId};
use atto_eventlog_bank::{guest, Account, Command::*, Error, Local, Reply};
use std::path::Path;
use std::process::Command as Process;

const PATH: &str = "ATTO_BANK_CRASH_PATH";

fn stream() -> StreamId {
    StreamId::new("tenant", "bank", "account", Key::Int(7)).unwrap()
}

fn account(path: &Path, epoch: i64) -> Account<Local> {
    Account::activate(Local::open(path, stream(), epoch).unwrap()).unwrap()
}

fn yes(balance: i64) -> Reply {
    Reply {
        accepted: true,
        balance,
    }
}

/// Not a test by itself: the parent runs this binary again as the first owner.
#[test]
fn first_owner_process() {
    let Ok(path) = std::env::var(PATH) else {
        return;
    };
    let mut account = account(Path::new(&path), 1);
    account.handle("open", Deposit(100)).unwrap();
    account.handle("rent", Withdraw(30)).unwrap();
    // The withdrawal is committed and nobody has been told.
    std::process::abort();
}

#[test]
fn a_new_owner_finishes_what_the_dead_owner_committed() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("journal.db");
    let output = Process::new(std::env::current_exe().unwrap())
        .args(["first_owner_process", "--exact"])
        .env(PATH, &path)
        .output()
        .unwrap();
    assert!(!output.status.success());

    let mut second = account(&path, 2);
    assert_eq!((second.balance(), second.head()), (70, 2));
    // The caller retries. It gets the original answer and pays once.
    assert_eq!(second.handle("rent", Withdraw(30)).unwrap(), yes(70));
    assert_eq!((second.balance(), second.head()), (70, 2));
    assert!(matches!(
        second.handle("rent", Withdraw(31)),
        Err(Error::Journal(JournalError::OperationConflict))
    ));
    assert_eq!(second.handle("food", Withdraw(20)).unwrap(), yes(50));
    // An old retry still gets its own answer, not the current balance.
    assert_eq!(second.handle("rent", Withdraw(30)).unwrap(), yes(70));
    assert_eq!(second.balance(), 50);
}

#[test]
fn an_owner_that_wakes_up_late_cannot_spend() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("journal.db");
    let mut first = account(&path, 1);
    first.handle("open", Deposit(100)).unwrap();
    let mut second = account(&path, 2);
    assert_eq!(second.handle("rent", Withdraw(80)).unwrap(), yes(20));
    // The first owner still believes the balance is 100.
    assert_eq!(first.balance(), 100);
    assert!(matches!(
        first.handle("late", Withdraw(90)),
        Err(Error::Journal(JournalError::StaleEpoch { current: 2 }))
    ));
    assert!(matches!(
        first.handle("late", Deposit(1)),
        Err(Error::Closed)
    ));
    assert_eq!(account(&path, 3).balance(), 20);
}

#[test]
fn a_refusal_is_remembered_after_the_reason_is_gone() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("journal.db");
    let refused = Reply {
        accepted: false,
        balance: 0,
    };
    let mut first = account(&path, 1);
    assert_eq!(first.handle("early", Withdraw(5)).unwrap(), refused);
    first.handle("open", Deposit(100)).unwrap();
    let mut second = account(&path, 2);
    assert_eq!(second.handle("early", Withdraw(5)).unwrap(), refused);
    assert_eq!((second.balance(), second.head()), (100, 1));
}

#[test]
fn replay_over_many_pages_matches_live_state() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("journal.db");
    let mut live = account(&path, 1);
    for n in 1..=600 {
        let command = if n % 3 == 0 { Withdraw(n) } else { Deposit(n) };
        live.handle(&format!("op{n}"), command).unwrap();
    }
    let replayed = account(&path, 2);
    assert_eq!(
        (replayed.balance(), replayed.head()),
        (live.balance(), live.head())
    );
    assert!(live.head() > 512);
}

#[test]
fn an_event_from_an_unknown_version_stops_activation() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("journal.db");
    let mut journal = Journal::open(&path).unwrap();
    journal.fence(&stream(), 1).unwrap();
    let future = [Event {
        kind: 1,
        schema: 2,
        payload: 5i64.to_be_bytes().to_vec(),
    }];
    let append = atto_eventlog::Append {
        epoch: 1,
        expected: 0,
        operation: "future",
        request: b"",
        events: &future,
        receipt: b"",
        outbox: &[],
    };
    journal.append(&stream(), append).unwrap();
    assert!(matches!(
        Account::activate(Local::open(&path, stream(), 2).unwrap()),
        Err(Error::Unreadable)
    ));
}

#[test]
fn compiled_guest_matches_the_written_rules() {
    const LIMIT: i64 = 1_000_000_000_000;
    let values = [
        i64::MIN,
        -LIMIT,
        -1,
        0,
        1,
        2,
        99,
        100,
        101,
        LIMIT - 1,
        LIMIT,
        LIMIT + 1,
        i64::MAX,
    ];
    for balance in values.into_iter().filter(|b| (0..=LIMIT).contains(b)) {
        for amount in values {
            let valid = (1..=LIMIT).contains(&amount);
            let deposit = if valid && balance <= LIMIT - amount {
                amount
            } else {
                0
            };
            let withdraw = if valid && amount <= balance {
                -amount
            } else {
                0
            };
            for (command, expected) in [(1, deposit), (2, withdraw), (0, 0), (3, 0)] {
                let change = guest::decide(balance, command, amount).unwrap();
                assert_eq!(change, expected, "{balance} {command} {amount}");
                let after = guest::apply_event(balance, change).unwrap();
                assert!((0..=LIMIT).contains(&after));
            }
        }
    }
    // Checked arithmetic reaches the host as an error, not a wrapped number.
    assert!(matches!(
        guest::apply_event(i64::MAX, 1),
        Err(Error::Guest(1))
    ));
}
