//! A client that finds the leader and repeats what it cannot be sure about.
use crate::peers::{node_name, Stream as Connection};
use crate::wire::{read_frame, write_frame, Request, Response, Status, MAX_FRAME};
use atto_eventlog::{
    command, Append, Appended, Effect, Error as JournalError, Outcome, Recorded, StreamId,
};
use std::io;
use std::net::ToSocketAddrs;
use std::thread;
use std::time::{Duration, Instant};

const PAUSE: Duration = Duration::from_millis(50);
/// Longer than a node waits for a commit, so the node's answer comes first.
const ANSWER_WAIT: Duration = Duration::from_secs(8);

/// A node's ID and the address where it listens for clients.
#[derive(Clone, Debug)]
pub struct Member {
    pub id: u64,
    pub address: String,
}

/// This client's certificate, its key, and the authority that signed the nodes.
#[derive(Clone)]
pub struct Identity {
    pub ca: Vec<u8>,
    pub cert: Vec<u8>,
    pub key: Vec<u8>,
}

#[derive(Debug)]
pub enum Error {
    /// The journal refused. Repeating it gives the same answer.
    Refused(JournalError),
    /// Time ran out and the command may have committed, or may still commit.
    /// Repeat the same command, never the same request under a new ID.
    Unknown,
    /// Time ran out and the command was never accepted.
    Unavailable,
    /// The certificate does not allow this, or the command is malformed.
    Forbidden,
}

#[derive(Debug)]
pub struct Applied {
    pub index: u64,
    pub outcome: Outcome,
    /// An earlier try may already have committed this command.
    pub repeated: bool,
}

pub struct Client {
    members: Vec<Member>,
    identity: Identity,
    at: usize,
    /// One open connection per member, so that looking for the leader is cheap.
    sessions: Vec<Option<Box<dyn Connection>>>,
    seen: u64,
    /// How long one call may take, all its tries together.
    pub patience: Duration,
}

impl Client {
    pub fn new(members: Vec<Member>, identity: Identity) -> Self {
        assert!(!members.is_empty());
        Self {
            sessions: members.iter().map(|_| None).collect(),
            members,
            identity,
            at: 0,
            seen: 0,
            patience: Duration::from_secs(30),
        }
    }

    /// The highest log index that this client has seen take effect.
    pub fn seen(&self) -> u64 {
        self.seen
    }

    /// Submit bytes from `atto_eventlog::command` until they take effect.
    /// A command may take effect more than once if it can. `append` cannot,
    /// because the journal remembers its operation ID.
    pub fn submit(&mut self, command: &[u8]) -> Result<Applied, Error> {
        let mut repeated = false;
        let request = Request::Submit(command.to_vec());
        let result = self.until(|client| match client.ask(&request) {
            Ok(Response::Applied { index, outcome }) => {
                client.seen = client.seen.max(index);
                Some(Ok(Applied {
                    index,
                    outcome,
                    repeated,
                }))
            }
            Ok(Response::Forbidden) => Some(Err(Error::Forbidden)),
            Ok(Response::NotLeader | Response::Busy) | Err(Failed::BeforeSending) => None,
            Ok(_) | Err(Failed::AfterSending) => {
                repeated = true;
                None
            }
        });
        result.unwrap_or(Err(match repeated {
            true => Error::Unknown,
            false => Error::Unavailable,
        }))
    }

    /// Status of the node that this client would ask next, or `None` if it
    /// does not answer. Then the client moves on to the next one.
    pub fn status(&mut self) -> Option<(u64, Status)> {
        let id = self.members[self.at].id;
        match self.ask(&Request::Status) {
            Ok(Response::Status(status)) => Some((id, status)),
            _ => {
                self.next();
                None
            }
        }
    }

    fn read(&mut self, request: &Request) -> Result<Response, Error> {
        let result = self.until(|client| match client.ask(request) {
            Ok(Response::Refused(refusal)) => Some(Err(Error::Refused(refusal))),
            Ok(Response::Forbidden) => Some(Err(Error::Forbidden)),
            Ok(page @ (Response::Events(_) | Response::Effects(_))) => Some(Ok(page)),
            _ => None,
        });
        result.unwrap_or(Err(Error::Unavailable))
    }

    /// Try one node after another until one gives an answer.
    fn until<T>(&mut self, mut attempt: impl FnMut(&mut Self) -> Option<T>) -> Option<T> {
        let end = Instant::now() + self.patience;
        let mut tries = 0;
        loop {
            if let Some(answer) = attempt(self) {
                return Some(answer);
            }
            self.next();
            tries += 1;
            if Instant::now() >= end {
                return None;
            }
            if tries % self.members.len() == 0 {
                thread::sleep(PAUSE);
            }
        }
    }

    fn next(&mut self) {
        self.at = (self.at + 1) % self.members.len();
    }

    fn ask(&mut self, request: &Request) -> Result<Response, Failed> {
        let mut io = match self.sessions[self.at].take() {
            Some(open) => open,
            None => self.connect().map_err(|_| Failed::BeforeSending)?,
        };
        let answer = write_frame(&mut io, &request.encode())
            .and_then(|()| read_frame(&mut io, MAX_FRAME))
            .map_err(|_| Failed::AfterSending)?;
        let response = Response::decode(&answer).ok_or(Failed::AfterSending)?;
        self.sessions[self.at] = Some(io);
        Ok(response)
    }

    fn connect(&self) -> io::Result<Box<dyn Connection>> {
        let member = &self.members[self.at];
        let address = member.address.to_socket_addrs()?.next();
        let Identity { ca, cert, key } = self.identity.clone();
        let stream = atto_transport::connect(
            address.ok_or(io::ErrorKind::NotFound)?,
            node_name(member.id),
            ca,
            cert,
            key,
        )
        .map_err(|e| io::Error::other(e.to_string()))?;
        stream.sock.set_read_timeout(Some(ANSWER_WAIT))?;
        Ok(Box::new(stream))
    }
}

enum Failed {
    BeforeSending,
    /// The node may have received the request.
    AfterSending,
}

/// One stream, as its owner uses it.
pub struct Stream {
    pub client: Client,
    id: StreamId,
}

impl Stream {
    pub fn new(client: Client, id: StreamId) -> Self {
        Self { client, id }
    }

    /// Become the owner. Returns the new epoch and the stream's head. Reads
    /// after this show everything that earlier owners wrote. Whether this
    /// process should be the owner is for the caller to decide: the last one
    /// to call wins.
    pub fn take(&mut self) -> Result<(i64, i64), Error> {
        let mut expected = 0;
        loop {
            let command = command::acquire(&self.id, expected);
            match self.client.submit(&command)?.outcome {
                Outcome::Acquired { epoch, head } => return Ok((epoch, head)),
                Outcome::Refused(JournalError::StaleEpoch { current }) => expected = current,
                Outcome::Refused(refusal) => return Err(Error::Refused(refusal)),
                _ => return Err(Error::Unknown),
            }
        }
    }

    /// Commit one command's events and receipt. On a repeat that finds this
    /// owner's own first try, the answer is `Committed`, as it would have been.
    pub fn append(&mut self, append: &Append<'_>) -> Result<Appended, Error> {
        let bytes = command::append(&self.id, append).map_err(Error::Refused)?;
        appended(self.client.submit(&bytes)?, append.expected)
    }

    /// Record that a receiver confirmed an effect.
    pub fn delivered(&mut self, epoch: i64, effect: &Effect) -> Result<bool, Error> {
        let command = command::delivered(&self.id, epoch, effect);
        match self.client.submit(&command)?.outcome {
            Outcome::Delivered(found) => Ok(found),
            Outcome::Refused(refusal) => Err(Error::Refused(refusal)),
            _ => Err(Error::Unknown),
        }
    }

    /// Events after `after`. An empty page is the end. A page can be shorter
    /// than `limit` before the end.
    pub fn read(&mut self, after: i64, limit: u32) -> Result<Vec<Recorded>, Error> {
        let request = Request::Read {
            seen: self.client.seen,
            stream: self.id.encode(),
            after,
            limit,
        };
        match self.client.read(&request)? {
            Response::Events(events) => Ok(events),
            _ => Err(Error::Unavailable),
        }
    }

    /// Effects that no receiver has confirmed.
    pub fn pending(&mut self, epoch: i64, limit: u32) -> Result<Vec<Effect>, Error> {
        let request = Request::Pending {
            seen: self.client.seen,
            stream: self.id.encode(),
            epoch,
            limit,
        };
        match self.client.read(&request)? {
            Response::Effects(effects) => Ok(effects),
            _ => Err(Error::Unavailable),
        }
    }
}

/// What an append means to an owner that decided at the head `expected`.
fn appended(applied: Applied, expected: i64) -> Result<Appended, Error> {
    match applied.outcome {
        // It was written after `expected`, which only this owner could do.
        Outcome::Appended(Appended::Replayed(receipt))
            if applied.repeated && receipt.head > expected =>
        {
            Ok(Appended::Committed(receipt))
        }
        Outcome::Appended(appended) => Ok(appended),
        Outcome::Refused(refusal) => Err(Error::Refused(refusal)),
        _ => Err(Error::Unknown),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use atto_eventlog::Receipt;

    #[test]
    fn an_owner_recognises_its_own_first_try() {
        let replay = |head, repeated| {
            let receipt = Receipt {
                head,
                events: 1,
                reply: vec![],
            };
            let applied = Applied {
                index: 9,
                outcome: Outcome::Appended(Appended::Replayed(receipt)),
                repeated,
            };
            matches!(appended(applied, 4), Ok(Appended::Committed(_)))
        };
        assert!(replay(5, true));
        // An old operation, or one that a caller sent again on purpose.
        assert!(!replay(4, true));
        assert!(!replay(5, false));
    }
}
