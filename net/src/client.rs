//! A client that finds the leader and repeats what it cannot be sure about.
use crate::peers::{node_name, Stream as Connection};
use crate::wire::{
    read_frame, write_frame, Group, Request, Response, Status, MAX_EACH, MAX_EACH_BYTES, MAX_FRAME,
};
use atto_eventlog::{
    command, AllAppended, Append, Appended, Decision, Effect, Error as JournalError, InDoubt,
    Outcome, Part, Peer, Preparation, Receipt, Recorded, Snapshot, StreamId, TransactionId,
};
use atto_eventlog_raft::MAX_COMMAND;
use std::io;
use std::net::ToSocketAddrs;
use std::thread;
use std::time::{Duration, Instant};

const PAUSE: Duration = Duration::from_millis(50);
/// Between two tries to take a stream that has an owner.
const HELD_PAUSE: Duration = Duration::from_millis(100);
/// Longer than a node waits for a commit, so the node's answer comes first.
const ANSWER_WAIT: Duration = Duration::from_secs(8);
/// Between two looks at who is in the group.
const LOOK: Duration = Duration::from_secs(30);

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
    /// The command may have committed, or may still commit. Time ran out, or someone took
    /// the stream between two tries.
    /// Repeat the same command, never the same request under a new ID.
    Unknown,
    /// Time ran out and the command was never accepted.
    Unavailable,
    /// The stream has an owner that renews its lease. Try again later.
    Held,
    /// The certificate does not allow this, or the command is malformed.
    Forbidden,
    /// Nothing changed. These nodes do not know this kind of command, or do not
    /// answer. Update or start them first. They would stop when they read it.
    Outdated(Vec<u64>),
    /// Nothing changed. These nodes have almost no disk space left, and too few
    /// others do. Reading still works. Free some space or replace nodes.
    Full(Vec<u64>),
}

#[derive(Debug)]
pub struct Applied {
    pub index: u64,
    pub outcome: Outcome,
    /// An earlier try may already have committed this command.
    pub repeated: bool,
}

pub struct Client {
    /// Each with its open connection, so that looking for the leader is cheap.
    members: Vec<(Member, Option<Box<dyn Connection>>)>,
    identity: Identity,
    at: usize,
    seen: u64,
    looked: Instant,
    /// How often to ask who is in the group, 30 seconds by default. It also asks
    /// after it has tried every node that it knows. A client
    /// that does not ask, or is away while all its nodes are replaced, needs
    /// new addresses by hand. `None` keeps to the nodes given to `new`.
    pub follow: Option<Duration>,
    /// How long one call may take, all its tries together.
    pub patience: Duration,
}

impl Client {
    pub fn new(members: Vec<Member>, identity: Identity) -> Self {
        assert!(!members.is_empty());
        Self {
            members: members.into_iter().map(|one| (one, None)).collect(),
            identity,
            at: 0,
            seen: 0,
            looked: Instant::now(),
            follow: Some(LOOK),
            patience: Duration::from_secs(30),
        }
    }

    /// The highest log index that this client has seen take effect.
    pub fn seen(&self) -> u64 {
        self.seen
    }

    /// From now on, only nodes that have applied this index of this group may answer.
    pub fn see(&mut self, index: u64) {
        self.seen = self.seen.max(index);
    }

    /// Submit bytes from `atto_eventlog::command` until they take effect.
    /// A command may take effect more than once if it can. `append` cannot,
    /// because the journal remembers its operation ID.
    pub fn submit(&mut self, command: &[u8]) -> Result<Applied, Error> {
        self.send(Request::Submit(command.to_vec()), false)
    }

    /// Submit several commands at once, which take effect one by one in this order. This
    /// takes about as long as one. Only for commands from `command::append` and
    /// `command::delivered`.
    ///
    /// Each has its own result, and one that is refused does not stop those after it.
    /// After one with another error, none was sent again. Those have the same error, or
    /// `Unknown` if an earlier try may still commit them. Nodes of an older version get
    /// the commands one at a time.
    pub fn submit_each(&mut self, commands: &[Vec<u8>]) -> Vec<Result<Applied, Error>> {
        let mut results = vec![];
        let mut rest = commands;
        while !rest.is_empty() {
            let mut room = MAX_EACH_BYTES;
            let fits = rest.iter().take(MAX_EACH).take_while(|one| {
                let left = room.checked_sub(one.len() + 4);
                room = left.unwrap_or(0);
                left.is_some()
            });
            let (now, later) = rest.split_at(fits.count().max(1));
            rest = later;
            let stopped = self.each(now, &mut results);
            if let Some(error) = stopped {
                let not_sent = rest.iter().map(|_| Err(error.again(false)));
                results.extend(not_sent);
                break;
            }
        }
        results
    }

    /// The error that stops all others, if there is one.
    fn each(
        &mut self,
        commands: &[Vec<u8>],
        results: &mut Vec<Result<Applied, Error>>,
    ) -> Option<Error> {
        let request = Request::SubmitEach(commands.to_vec());
        // What one node says to all of them, or whether they may have arrived there.
        let first = self.until(|client| match client.ask(&request) {
            Ok(Response::Each(all)) if all.len() == commands.len() => {
                let none = |one: &Response| matches!(one, Response::NotLeader | Response::Busy);
                (!all.iter().all(none)).then_some(Ok(all))
            }
            Ok(Response::NotLeader | Response::Busy) | Err(Failed::BeforeSending) => None,
            // A node that does not know this request answers so, and does nothing.
            Ok(Response::Forbidden) => Some(Err(false)),
            Ok(_) | Err(Failed::AfterSending) => Some(Err(true)),
        });
        let (answers, lost) = match first {
            Some(Ok(all)) => (all, false),
            Some(Err(lost)) => (vec![], lost),
            None => {
                results.extend(commands.iter().map(|_| Err(Error::Unavailable)));
                return Some(Error::Unavailable);
            }
        };
        // Those without a final answer go alone, still in this order.
        let mut answers = answers.into_iter();
        let mut stopped: Option<Error> = None;
        for command in commands {
            let (answer, mut sent) = (answers.next(), lost);
            let result = match answer {
                Some(Response::Applied { index, outcome }) => {
                    self.seen = self.seen.max(index);
                    let repeated = false;
                    Ok(Applied {
                        index,
                        outcome,
                        repeated,
                    })
                }
                other => {
                    sent |= matches!(other, Some(Response::Unknown));
                    match &stopped {
                        Some(error) => Err(error.again(sent)),
                        None => self.send(Request::Submit(command.clone()), sent),
                    }
                }
            };
            if let (None, Err(error)) = (&stopped, &result) {
                stopped = Some(error.again(false));
            }
            results.push(result);
        }
        stopped
    }

    /// Commit one command that changes several streams, or nothing at all. The caller
    /// must own all of them, and they must belong to one tenant. This group is enough
    /// for that: the command is one entry in its log.
    ///
    /// Every node must know this kind of command, or the answer is `Outdated`. All
    /// parts together must fit in one command of `atto_eventlog_raft::MAX_COMMAND`
    /// bytes. Another client that reads these streams next should `see` this
    /// client's `seen`, or a node that is behind may answer it.
    pub fn append_all(
        &mut self,
        operation: &str,
        request: &[u8],
        parts: &[Part<'_>],
    ) -> Result<AllAppended, Error> {
        let bytes = command::append_all(operation, request, parts).map_err(Error::Refused)?;
        let applied = self.submit(small(&bytes)?)?;
        let expected: Vec<_> = parts.iter().map(|part| part.expected).collect();
        all_appended(applied, &expected)
    }

    /// `Stream::resolve` for `append_all`. `owners` names the same streams, each with
    /// its epoch. An earlier try can still commit after `None`, unless something else
    /// is appended to one of them first.
    pub fn resolve_all(
        &mut self,
        operation: &str,
        request: &[u8],
        owners: &[(&StreamId, i64)],
    ) -> Result<Option<Vec<Receipt>>, Error> {
        // As in `Stream::resolve`: no stream has this head.
        let parts: Vec<_> = owners
            .iter()
            .map(|(stream, epoch)| Part {
                stream,
                epoch: *epoch,
                expected: i64::MAX,
                events: &[],
                receipt: &[],
                outbox: &[],
            })
            .collect();
        let bytes = command::append_all(operation, request, &parts).map_err(Error::Refused)?;
        match self.submit(small(&bytes)?)?.outcome {
            Outcome::AllAppended(found) => Ok(Some(found.receipts().to_vec())),
            Outcome::Refused(JournalError::Part { error, .. })
                if matches!(*error, JournalError::SequenceConflict { .. }) =>
            {
                Ok(None)
            }
            Outcome::Refused(refusal) => Err(Error::Refused(refusal)),
            _ => Err(Error::Unknown),
        }
    }

    /// Add a node, remove one, or both. Only for an administrator. The new node
    /// can start before or after this, with an empty directory.
    ///
    /// Success means that the group will change, by itself and under any leader.
    /// `group` tells when it has. Sending the same change again is harmless.
    pub fn change(&mut self, add: Option<&Peer>, remove: Option<u64>) -> Result<(), Error> {
        self.change_despite(add, remove, &[])
    }

    /// The same when other nodes are gone for good and cannot say whether they
    /// know this command. If one comes back with an old version, it stops until
    /// it is updated.
    pub fn change_despite(
        &mut self,
        add: Option<&Peer>,
        remove: Option<u64>,
        lost: &[u64],
    ) -> Result<(), Error> {
        let command = command::change_members(add, remove).map_err(Error::Refused)?;
        let lost = lost.to_vec();
        match self.send(Request::Change { command, lost }, false)?.outcome {
            Outcome::MembersChanged => Ok(()),
            Outcome::Refused(refusal) => Err(Error::Refused(refusal)),
            _ => Err(Error::Unknown),
        }
    }

    /// Who is in the group. It includes every change this client has seen.
    pub fn group(&mut self) -> Result<Group, Error> {
        let request = Request::Members {
            seen: self.seen,
            complete: true,
        };
        match self.read(&request)? {
            Response::Members(group) => Ok(group),
            _ => Err(Error::Unavailable),
        }
    }

    /// `repeated` if an earlier try may have been accepted.
    fn send(&mut self, request: Request, mut repeated: bool) -> Result<Applied, Error> {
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
            Ok(Response::Held) => Some(Err(Error::Held)),
            // A leader that knew the nodes may have accepted an earlier try.
            Ok(Response::Outdated(nodes)) if !repeated => Some(Err(Error::Outdated(nodes))),
            // An earlier try may have been accepted before there was too little.
            Ok(Response::Full(_)) if repeated => Some(Err(Error::Unknown)),
            Ok(Response::Full(nodes)) => Some(Err(Error::Full(nodes))),
            Ok(Response::Refused(refusal)) => Some(Err(Error::Refused(refusal))),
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
        let id = self.members[self.at].0.id;
        match self.ask(&Request::Status) {
            Ok(Response::Status(status)) => Some((id, status)),
            _ => {
                self.next();
                None
            }
        }
    }

    /// Streams of this tenant that wait for a decision, in the order of their encodings,
    /// after one of them or from the start. At most `limit`, and at most 256. Nodes from
    /// before this request do not answer it.
    pub fn waiting(
        &mut self,
        tenant: &str,
        after: Option<&StreamId>,
        limit: u32,
    ) -> Result<Vec<StreamId>, Error> {
        let request = Request::Waiting {
            seen: self.seen,
            tenant: tenant.into(),
            after: after.map_or_else(Vec::new, StreamId::encode),
            limit,
        };
        let Response::Waiting(found) = self.read(&request)? else {
            return Err(Error::Unavailable);
        };
        let streams = found.iter().map(|one| StreamId::decode(one));
        streams.collect::<Option<_>>().ok_or(Error::Unavailable)
    }

    fn read(&mut self, request: &Request) -> Result<Response, Error> {
        let result = self.until(|client| match client.ask(request) {
            Ok(Response::Refused(refusal)) => Some(Err(Error::Refused(refusal))),
            Ok(Response::Forbidden) => Some(Err(Error::Forbidden)),
            Ok(
                answer @ (Response::Events(_)
                | Response::Effects(_)
                | Response::Renewed(_)
                | Response::Snapshot(_)
                | Response::InDoubt(_)
                | Response::Waiting(_)
                | Response::Decision(_)
                | Response::Members(_)),
            ) => Some(Ok(answer)),
            _ => None,
        });
        result.unwrap_or(Err(Error::Unavailable))
    }

    /// Try one node after another until one gives an answer.
    fn until<T>(&mut self, mut attempt: impl FnMut(&mut Self) -> Option<T>) -> Option<T> {
        let end = Instant::now() + self.patience;
        let (mut tries, mut lost) = (0, false);
        loop {
            let due = self
                .follow
                .is_some_and(|often| self.looked.elapsed() >= often);
            // A node that does not even answer that is not worth another wait.
            if !(due || lost) || self.look() {
                lost = false;
                if let Some(answer) = attempt(self) {
                    return Some(answer);
                }
            }
            self.next();
            tries += 1;
            if Instant::now() >= end {
                return None;
            }
            if tries % self.members.len() == 0 {
                // Maybe the leader is a node that this client does not know yet.
                lost = self.follow.is_some();
                thread::sleep(PAUSE);
            }
        }
    }

    /// Learn about nodes that joined, and forget those that left. False if the
    /// node does not answer.
    fn look(&mut self) -> bool {
        let request = Request::Members {
            seen: 0,
            complete: false,
        };
        let answer = self.ask(&request);
        if answer.is_err() {
            return false;
        }
        self.looked = Instant::now();
        let Ok(Response::Members(group)) = answer else {
            return true;
        };
        let here = self.members[self.at].0.id;
        for peer in group.added {
            if self.members.iter().all(|(one, _)| one.id != peer.id) {
                let (id, address) = (peer.id, peer.clients);
                self.members.push((Member { id, address }, None));
            }
        }
        // The node that answered may be behind, so keep it at least.
        let stays = |id| id == here || group.voters.contains(&id) || group.wanted.contains(&id);
        self.members.retain(|(one, _)| stays(one.id));
        let at = self.members.iter().position(|(one, _)| one.id == here);
        self.at = at.unwrap_or(0);
        true
    }

    fn next(&mut self) {
        self.at = (self.at + 1) % self.members.len();
    }

    fn ask(&mut self, request: &Request) -> Result<Response, Failed> {
        let mut io = match self.members[self.at].1.take() {
            Some(open) => open,
            None => self.connect().map_err(|_| Failed::BeforeSending)?,
        };
        let answer = write_frame(&mut io, &request.encode())
            .and_then(|()| read_frame(&mut io, MAX_FRAME))
            .map_err(|_| Failed::AfterSending)?;
        let response = Response::decode(&answer).ok_or(Failed::AfterSending)?;
        self.members[self.at].1 = Some(io);
        Ok(response)
    }

    fn connect(&self) -> io::Result<Box<dyn Connection>> {
        let member = &self.members[self.at].0;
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

impl Error {
    /// The same for a command that was `sent` before, or not.
    fn again(&self, sent: bool) -> Self {
        match self {
            _ if sent => Self::Unknown,
            Self::Forbidden => Self::Forbidden,
            Self::Held => Self::Held,
            Self::Outdated(nodes) => Self::Outdated(nodes.clone()),
            Self::Full(nodes) => Self::Full(nodes.clone()),
            // This one itself was never accepted.
            Self::Refused(_) | Self::Unknown | Self::Unavailable => Self::Unavailable,
        }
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
    /// after this show everything that earlier owners wrote.
    ///
    /// This waits until the last owner releases the stream or is silent for
    /// the length of a lease. `Held` means that `patience` ended first.
    /// The new owner has a lease too, and must `renew` it.
    pub fn take(&mut self) -> Result<(i64, i64), Error> {
        let end = Instant::now() + self.client.patience;
        loop {
            match self.try_take() {
                Err(Error::Held) if Instant::now() < end => thread::sleep(HELD_PAUSE),
                other => return other,
            }
        }
    }

    /// The same, but `Held` comes at once.
    pub fn try_take(&mut self) -> Result<(i64, i64), Error> {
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

    /// Tell the nodes that this owner is still there. Returns how long they
    /// will wait for the next time; call it again well before that.
    /// `StaleEpoch` means that the stream has another owner now.
    ///
    /// A lease only keeps others from taking the stream. It is never needed to
    /// append, and having one does not mean that an append will succeed.
    pub fn renew(&mut self, epoch: i64) -> Result<Duration, Error> {
        let request = Request::Renew {
            seen: self.client.seen,
            stream: self.id.encode(),
            epoch,
        };
        match self.client.read(&request)? {
            Response::Renewed(left) => Ok(Duration::from_millis(left)),
            _ => Err(Error::Unavailable),
        }
    }

    /// Let the next owner take the stream at once. Append nothing after this.
    pub fn release(&mut self, epoch: i64) -> Result<(), Error> {
        let request = Request::Release {
            seen: self.client.seen,
            stream: self.id.encode(),
            epoch,
        };
        self.client.read(&request).map(|_| ())
    }

    /// Commit one command's events and receipt. On a repeat that finds this
    /// owner's own first try, the answer is `Committed`, as it would have been.
    pub fn append(&mut self, append: &Append<'_>) -> Result<Appended, Error> {
        let bytes = command::append(&self.id, append).map_err(Error::Refused)?;
        appended(self.client.submit(small(&bytes)?)?, append.expected)
    }

    /// Commit several commands that were decided one after another: each expects the
    /// head that the one before it leaves. This takes about as long as one `append`.
    ///
    /// They are still separate. Any number of them from the start can be there after a
    /// failure, and each has its own result. If one is refused, those after it expect
    /// a head that does not come, and are refused too. Only one without events does not
    /// stop the others. An error for all means that nothing was sent.
    pub fn append_each(
        &mut self,
        appends: &[Append<'_>],
    ) -> Result<Vec<Result<Appended, Error>>, Error> {
        let encode = |one| {
            let bytes = command::append(&self.id, one).map_err(Error::Refused)?;
            small(&bytes)?;
            Ok(bytes)
        };
        let commands: Result<Vec<_>, Error> = appends.iter().map(encode).collect();
        let results = self.client.submit_each(&commands?).into_iter();
        let all = results.zip(appends);
        Ok(all
            .map(|(applied, one)| appended(applied?, one.expected))
            .collect())
    }

    /// The receipt of an operation, or `None` if it is not committed. An earlier
    /// try that is still on its way can commit later, unless something else is
    /// appended first. The same operation ID with another request is refused.
    pub fn resolve(
        &mut self,
        epoch: i64,
        operation: &str,
        request: &[u8],
    ) -> Result<Option<Receipt>, Error> {
        // The journal looks for the operation first. If it is new, no stream has
        // this head, so nothing is written.
        let question = Append {
            epoch,
            expected: i64::MAX,
            operation,
            request,
            events: &[],
            receipt: &[],
            outbox: &[],
        };
        let bytes = command::append(&self.id, &question).map_err(Error::Refused)?;
        match self.client.submit(small(&bytes)?)?.outcome {
            Outcome::Appended(found) => Ok(Some(found.receipt().clone())),
            Outcome::Refused(JournalError::SequenceConflict { .. }) => Ok(None),
            Outcome::Refused(refusal) => Err(Error::Refused(refusal)),
            _ => Err(Error::Unknown),
        }
    }

    /// Promise a change for a transaction whose home is a stream of another group, or of
    /// this one. See `Journal::prepare`. `home` is for whoever owns this stream next:
    /// it must be enough to find the home. All nodes must run a version that knows this.
    pub fn prepare(&mut self, append: &Append<'_>, home: &[u8]) -> Result<Preparation, Error> {
        let bytes = command::prepare(&self.id, append, home).map_err(Error::Refused)?;
        let applied = self.client.submit(small(&bytes)?)?;
        match applied.outcome {
            Outcome::Prepared(preparation) => Ok(preparation),
            Outcome::Refused(refusal) => Err(refused(refusal, applied.repeated)),
            _ => Err(Error::Unknown),
        }
    }

    /// Make the promised change visible, because the home has committed.
    pub fn commit_prepared(&mut self, epoch: i64, id: &TransactionId) -> Result<Receipt, Error> {
        self.follow(&command::commit_prepared(&self.id, epoch, id))
    }

    /// On the home, decide that the transaction is cancelled. On the others, follow that.
    /// `OperationConflict` means that it is committed.
    pub fn cancel(
        &mut self,
        epoch: i64,
        id: &TransactionId,
        receipt: &[u8],
    ) -> Result<Receipt, Error> {
        let bytes = command::cancel(&self.id, epoch, id, receipt).map_err(Error::Refused)?;
        self.follow(&bytes)
    }

    fn follow(&mut self, command: &[u8]) -> Result<Receipt, Error> {
        let applied = self.client.submit(small(command)?)?;
        match applied.outcome {
            Outcome::Followed(receipt) => Ok(receipt),
            Outcome::Refused(refusal) => Err(refused(refusal, applied.repeated)),
            _ => Err(Error::Unknown),
        }
    }

    /// The transaction that this stream waits for. A new owner must ask before it
    /// appends.
    pub fn in_doubt(&mut self) -> Result<Option<InDoubt>, Error> {
        let request = Request::InDoubt {
            seen: self.client.seen,
            stream: self.id.encode(),
        };
        match self.client.read(&request)? {
            Response::InDoubt(found) => Ok(found),
            _ => Err(Error::Unavailable),
        }
    }

    /// What this stream, as the home, has decided. Anyone of the tenant may ask. `None`
    /// is not an answer yet. To get one, `take` this stream and `cancel`.
    pub fn decision(&mut self, id: &TransactionId) -> Result<Option<(Decision, Receipt)>, Error> {
        let request = Request::Decision {
            seen: self.client.seen,
            stream: self.id.encode(),
            id: id.clone(),
        };
        match self.client.read(&request)? {
            Response::Decision(found) => Ok(found),
            _ => Err(Error::Unavailable),
        }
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

    /// Save the state at the stream's head, so that the next owner can read
    /// fewer events. If this fails, nothing is lost but time.
    pub fn save_snapshot(&mut self, snapshot: &Snapshot) -> Result<(), Error> {
        let bytes = command::save_snapshot(&self.id, snapshot).map_err(Error::Refused)?;
        match self.client.submit(small(&bytes)?)?.outcome {
            Outcome::SnapshotSaved => Ok(()),
            Outcome::Refused(refusal) => Err(Error::Refused(refusal)),
            _ => Err(Error::Unknown),
        }
    }

    /// The last snapshot, if there is one that fits the events. Go on with
    /// `read` after its sequence.
    pub fn snapshot(&mut self) -> Result<Option<Snapshot>, Error> {
        let request = Request::Snapshot {
            seen: self.client.seen,
            stream: self.id.encode(),
        };
        match self.client.read(&request)? {
            Response::Snapshot(snapshot) => Ok(snapshot),
            _ => Err(Error::Unavailable),
        }
    }

    /// Effects that no receiver has confirmed.
    pub fn pending(&mut self, epoch: i64, limit: u32) -> Result<Vec<Effect>, Error> {
        self.pending_after(epoch, 0, limit)
    }

    /// The same without the first `skip`, to get more than fit in one answer.
    /// An empty page is the end.
    pub fn pending_after(
        &mut self,
        epoch: i64,
        skip: u32,
        limit: u32,
    ) -> Result<Vec<Effect>, Error> {
        let request = Request::Pending {
            seen: self.client.seen,
            stream: self.id.encode(),
            epoch,
            limit,
            skip,
        };
        match self.client.read(&request)? {
            Response::Effects(effects) => Ok(effects),
            _ => Err(Error::Unavailable),
        }
    }
}

/// Nodes do not accept a longer command.
fn small(command: &[u8]) -> Result<&[u8], Error> {
    match command.len() > MAX_COMMAND {
        true => Err(Error::Refused(JournalError::Limit)),
        false => Ok(command),
    }
}

/// The journal looks at the owner before it looks for the operation. So if someone took
/// the stream between two tries, the first one may have committed.
fn refused(refusal: JournalError, repeated: bool) -> Error {
    let reason = match &refusal {
        JournalError::Part { error, .. } => error,
        other => other,
    };
    match reason {
        JournalError::StaleEpoch { .. } if repeated => Error::Unknown,
        _ => Error::Refused(refusal),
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
        Outcome::Refused(refusal) => Err(refused(refusal, applied.repeated)),
        _ => Err(Error::Unknown),
    }
}

/// The same for several streams. They were written together, so one receipt that
/// is newer than the decision is enough.
fn all_appended(applied: Applied, expected: &[i64]) -> Result<AllAppended, Error> {
    match applied.outcome {
        Outcome::AllAppended(AllAppended::Replayed(receipts))
            if applied.repeated
                && receipts
                    .iter()
                    .zip(expected)
                    .any(|(one, at)| one.head > *at) =>
        {
            Ok(AllAppended::Committed(receipts))
        }
        Outcome::AllAppended(appended) => Ok(appended),
        Outcome::Refused(refusal) => Err(refused(refusal, applied.repeated)),
        _ => Err(Error::Unknown),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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

    #[test]
    fn a_new_owner_does_not_prove_that_the_first_try_failed() {
        let stale = || JournalError::StaleEpoch { current: 9 };
        let in_part = |error| JournalError::Part {
            part: 1,
            error: Box::new(error),
        };
        let applied = |error, repeated| Applied {
            index: 9,
            outcome: Outcome::Refused(error),
            repeated,
        };
        let moved = || JournalError::SequenceConflict { head: 5 };
        let one = |error, repeated| appended(applied(error, repeated), 4);
        let all = |error, repeated| all_appended(applied(in_part(error), repeated), &[4, 7]);
        assert!(matches!(one(stale(), true), Err(Error::Unknown)));
        assert!(matches!(all(stale(), true), Err(Error::Unknown)));
        assert!(matches!(one(stale(), false), Err(Error::Refused(_))));
        assert!(matches!(all(stale(), false), Err(Error::Refused(_))));
        // The journal looked for the operation before it said this.
        assert!(matches!(one(moved(), true), Err(Error::Refused(_))));
        assert!(matches!(all(moved(), true), Err(Error::Refused(_))));
    }

    #[test]
    fn an_owner_recognises_its_own_first_try_on_several_streams() {
        let replay = |heads: [i64; 2], repeated| {
            let receipts = heads.map(|head| Receipt {
                head,
                events: 1,
                reply: vec![],
            });
            let applied = Applied {
                index: 9,
                outcome: Outcome::AllAppended(AllAppended::Replayed(receipts.to_vec())),
                repeated,
            };
            matches!(
                all_appended(applied, &[4, 7]),
                Ok(AllAppended::Committed(_))
            )
        };
        // A part without events keeps its head.
        assert!(replay([5, 8], true) && replay([5, 7], true) && replay([4, 8], true));
        assert!(!replay([4, 7], true));
        assert!(!replay([5, 8], false));
    }
}
