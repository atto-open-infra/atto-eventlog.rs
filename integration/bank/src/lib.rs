//! A bank account whose rules are compiled Atto and whose state is its events.
//! The host owns the journal. The guest sees only integers.

pub mod guest;

use atto_eventlog::{Append, Appended, Error as JournalError, Event, Journal, Receipt, StreamId};
use std::path::Path;

/// Balance changed. The payload is the signed change, big endian.
const CHANGED: u32 = 1;
const SCHEMA: u32 = 1;
const PAGE: u32 = 256;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Command {
    Deposit(i64),
    Withdraw(i64),
}

impl Command {
    fn parts(self) -> (i64, i64) {
        match self {
            Self::Deposit(amount) => (1, amount),
            Self::Withdraw(amount) => (2, amount),
        }
    }

    fn encode(self) -> [u8; 16] {
        let (kind, amount) = self.parts();
        let mut out = [0; 16];
        out[..8].copy_from_slice(&kind.to_be_bytes());
        out[8..].copy_from_slice(&amount.to_be_bytes());
        out
    }
}

/// The answer to a command. A retry gets the same one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Reply {
    pub accepted: bool,
    pub balance: i64,
}

#[derive(Debug)]
pub enum Error {
    Journal(JournalError),
    /// The guest reported a checked failure, such as overflow.
    Guest(i32),
    /// An event or receipt this version cannot read. It is never skipped.
    Unreadable,
    /// An earlier failure left this instance unsure of its state. Reopen it.
    Closed,
}

impl From<JournalError> for Error {
    fn from(error: JournalError) -> Self {
        Self::Journal(error)
    }
}

/// One active account. It is the only writer while its epoch is current.
pub struct Account {
    journal: Journal,
    stream: StreamId,
    epoch: i64,
    head: i64,
    balance: i64,
    open: bool,
}

impl Account {
    /// Take ownership, then rebuild the balance from its events.
    pub fn activate(path: &Path, stream: StreamId, epoch: i64) -> Result<Self, Error> {
        let mut journal = Journal::open(path)?;
        let head = journal.fence(&stream, epoch)?;
        let (mut at, mut balance) = (0, 0);
        while at < head {
            for recorded in journal.read(&stream, at, PAGE)? {
                balance = guest::apply_event(balance, change(&recorded.event)?)?;
                at = recorded.sequence;
            }
        }
        Ok(Self {
            journal,
            stream,
            epoch,
            head,
            balance,
            open: true,
        })
    }

    pub fn balance(&self) -> i64 {
        self.balance
    }

    pub fn head(&self) -> i64 {
        self.head
    }

    /// Decide, commit, then change the balance, in that order.
    pub fn handle(&mut self, operation: &str, command: Command) -> Result<Reply, Error> {
        if !self.open {
            return Err(Error::Closed);
        }
        let (kind, amount) = command.parts();
        let change = guest::decide(self.balance, kind, amount)?;
        // Applied before the append, so an event that cannot be applied is
        // never stored. The result is not visible until the commit succeeds.
        let next = guest::apply_event(self.balance, change)?;
        let accepted = change != 0;
        let events: &[Event] = if accepted {
            &[Event {
                kind: CHANGED,
                schema: SCHEMA,
                payload: change.to_be_bytes().to_vec(),
            }]
        } else {
            &[]
        };
        let mut receipt = vec![accepted as u8];
        receipt.extend(next.to_be_bytes());
        let result = self.journal.append(
            &self.stream,
            Append {
                epoch: self.epoch,
                expected: self.head,
                operation,
                request: &command.encode(),
                events,
                receipt: &receipt,
                outbox: &[],
            },
        );
        match result {
            Ok(Appended::Committed(receipt)) => {
                self.head = receipt.head;
                self.balance = next;
                reply(&receipt)
            }
            Ok(Appended::Replayed(receipt)) => reply(&receipt),
            Err(JournalError::OperationConflict) => Err(JournalError::OperationConflict.into()),
            Err(error) => {
                self.open = false;
                Err(error.into())
            }
        }
    }
}

fn change(event: &Event) -> Result<i64, Error> {
    if (event.kind, event.schema) != (CHANGED, SCHEMA) {
        return Err(Error::Unreadable);
    }
    let bytes = event.payload.as_slice().try_into();
    Ok(i64::from_be_bytes(bytes.map_err(|_| Error::Unreadable)?))
}

fn reply(receipt: &Receipt) -> Result<Reply, Error> {
    match receipt.reply.as_slice() {
        [accepted @ (0 | 1), balance @ ..] => Ok(Reply {
            accepted: *accepted == 1,
            balance: i64::from_be_bytes(balance.try_into().map_err(|_| Error::Unreadable)?),
        }),
        _ => Err(Error::Unreadable),
    }
}
