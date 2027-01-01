//! Accounts in two groups of nodes, and how their owners end a transfer.
use atto_eventlog::{Append, Decision, Error as JournalError, Event, TransactionId};
use atto_eventlog_net::{Error, Stream};

pub fn id(operation: &str) -> TransactionId {
    TransactionId::new(operation, operation.as_bytes())
}

/// An account as its owner knows it.
pub struct Account {
    pub stream: Stream,
    pub epoch: i64,
    pub history: Vec<(String, i64)>,
}

impl Account {
    pub fn balance(&self) -> i64 {
        self.history.iter().map(|(_, amount)| amount).sum()
    }

    pub fn read(&mut self) -> Result<(), Error> {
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

    pub fn change<T>(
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

    pub fn follow(&mut self, id: &TransactionId, decision: Decision) -> Result<(), Error> {
        match decision {
            Decision::Committed => self.stream.commit_prepared(self.epoch, id),
            Decision::Cancelled => self.stream.cancel(self.epoch, id, b"no"),
        }
        .map(drop)
    }
}

/// The decision of a home. If there is none, take the home and cancel.
pub fn settle(home: &mut Account, id: &TransactionId) -> Result<Decision, Error> {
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
