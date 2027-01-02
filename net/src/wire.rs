//! Bytes between a client and a node, and the framing that both connections use.
//! Every frame is a length and a body. Every number is big endian.
use atto_eventlog::{
    AllAppended, Appended, Decision, Effect, Error as JournalError, Event, InDoubt, Outcome, Peer,
    Preparation, Receipt, Recorded, Snapshot, TransactionId,
};
use std::io::{self, Read, Write};

/// Bytes in one frame. A page of events is cut to fit.
pub const MAX_FRAME: usize = 1024 * 1024;
/// Commands in one `SubmitEach`, and their bytes together with their lengths.
pub(crate) const MAX_EACH: usize = 64;
pub(crate) const MAX_EACH_BYTES: usize = 64 * 1024;
const VERSION: u8 = 1;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Request {
    /// Bytes from `atto_eventlog::command`.
    Submit(Vec<u8>),
    /// Each of these on its own, in this order. Only commands that need nothing but
    /// their place in the log: an append, or a delivered effect.
    SubmitEach(Vec<Vec<u8>>),
    /// Events after `after`, from a node that has applied index `seen`.
    Read {
        seen: u64,
        stream: Vec<u8>,
        after: i64,
        limit: u32,
    },
    Pending {
        seen: u64,
        stream: Vec<u8>,
        epoch: i64,
        limit: u32,
        /// Leave out this many at the start.
        skip: u32,
    },
    Status,
    /// The owner with this epoch is still there.
    Renew {
        seen: u64,
        stream: Vec<u8>,
        epoch: i64,
    },
    /// The owner with this epoch is done. Another one need not wait.
    Release {
        seen: u64,
        stream: Vec<u8>,
        epoch: i64,
    },
    Snapshot {
        seen: u64,
        stream: Vec<u8>,
    },
    /// The transaction that the stream waits for.
    InDoubt {
        seen: u64,
        stream: Vec<u8>,
    },
    /// Streams of the tenant that wait for a decision, after one of them or from the start.
    Waiting {
        seen: u64,
        tenant: String,
        after: Vec<u8>,
        limit: u32,
    },
    /// What the home `stream` has decided.
    Decision {
        seen: u64,
        stream: Vec<u8>,
        id: TransactionId,
    },
    /// Who is in the group, and who should be. With `complete`, only the leader
    /// answers, because no other node knows if a change is.
    Members {
        seen: u64,
        complete: bool,
    },
    /// Bytes from `command::change_members`. Only for administrators, who may
    /// say that some nodes are `lost` and need not know the command.
    Change {
        command: Vec<u8>,
        lost: Vec<u64>,
    },
}

/// What a node says about itself. It may be out of date when it arrives.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Status {
    pub leader: bool,
    pub applied: u64,
    /// Start of the Raft log that this node still holds.
    pub compacted: u64,
}

/// The nodes of the group, as one node knows them.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Group {
    /// Nodes whose votes count now.
    pub voters: Vec<u64>,
    /// Nodes that the group should have.
    pub wanted: Vec<u64>,
    /// True once the group is as wanted and its members know it. Until then, keep
    /// the removed nodes running. False if this does not come from the leader.
    pub complete: bool,
    /// The wanted nodes that joined after the group was created.
    pub added: Vec<Peer>,
}

#[derive(Debug)]
pub enum Response {
    /// The command is not committed and never will be. Ask another node.
    NotLeader,
    /// Too much is waiting. The command was not proposed.
    Busy,
    /// The command may commit, now or later. Send the same bytes again.
    Unknown,
    /// The certificate does not allow this stream, or the request is malformed.
    Forbidden,
    /// This node has not applied the index the reader has seen.
    Behind,
    Applied {
        index: u64,
        outcome: Outcome,
    },
    /// The journal refused a read.
    Refused(JournalError),
    Events(Vec<Recorded>),
    Effects(Vec<Effect>),
    Status(Status),
    /// The stream has an owner that was there a moment ago. Nothing changed.
    Held,
    /// The owner is known for this many milliseconds more.
    Renewed(u64),
    Snapshot(Option<Snapshot>),
    InDoubt(Option<InDoubt>),
    Waiting(Vec<Vec<u8>>),
    Decision(Option<(Decision, Receipt)>),
    Members(Group),
    /// Nothing was proposed. These nodes do not know the command, or did not say
    /// that they do, and would stop when they read it.
    Outdated(Vec<u64>),
    /// Nothing was proposed. These nodes have almost no disk space left, and the
    /// others are no majority.
    Full(Vec<u64>),
    /// One for each command of a `SubmitEach`. After the first that was not proposed,
    /// no other was.
    Each(Vec<Response>),
}

pub fn read_frame(io: &mut impl Read, max: usize) -> io::Result<Vec<u8>> {
    let mut length = [0; 4];
    io.read_exact(&mut length)?;
    let length = u32::from_be_bytes(length) as usize;
    if !(1..=max).contains(&length) {
        return Err(io::ErrorKind::InvalidData.into());
    }
    let mut body = vec![0; length];
    io.read_exact(&mut body)?;
    Ok(body)
}

/// One write, so that a small frame is one TLS record.
pub fn write_frame(io: &mut impl Write, body: &[u8]) -> io::Result<()> {
    let mut out = Vec::with_capacity(body.len() + 4);
    put(&mut out, body);
    io.write_all(&out)?;
    io.flush()
}

impl Request {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = vec![VERSION];
        match self {
            Self::Submit(command) => {
                out.push(1);
                out.extend(command);
            }
            Self::SubmitEach(commands) => {
                out.push(19);
                for command in commands {
                    put(&mut out, command);
                }
            }
            Self::Read {
                seen,
                stream,
                after: position,
                limit,
            }
            | Self::Pending {
                seen,
                stream,
                epoch: position,
                limit,
                ..
            } => {
                out.push(match self {
                    Self::Read { .. } => 2,
                    // Nodes that do not know `skip` can still read this.
                    Self::Pending { skip: 0, .. } => 3,
                    _ => 11,
                });
                out.extend(seen.to_be_bytes());
                put(&mut out, stream);
                out.extend(position.to_be_bytes());
                out.extend(limit.to_be_bytes());
                if let Self::Pending {
                    skip: skip @ 1.., ..
                } = self
                {
                    out.extend(skip.to_be_bytes());
                }
            }
            Self::Status => out.push(4),
            Self::Renew {
                seen,
                stream,
                epoch,
            }
            | Self::Release {
                seen,
                stream,
                epoch,
            } => {
                out.push(if matches!(self, Self::Renew { .. }) {
                    5
                } else {
                    6
                });
                out.extend(seen.to_be_bytes());
                put(&mut out, stream);
                out.extend(epoch.to_be_bytes());
            }
            Self::Snapshot { seen, stream } => {
                out.push(7);
                out.extend(seen.to_be_bytes());
                put(&mut out, stream);
            }
            Self::InDoubt { seen, stream } => {
                out.push(17);
                out.extend(seen.to_be_bytes());
                put(&mut out, stream);
            }
            Self::Waiting {
                seen,
                tenant,
                after,
                limit,
            } => {
                out.push(20);
                out.extend(seen.to_be_bytes());
                put(&mut out, tenant.as_bytes());
                put(&mut out, after);
                out.extend(limit.to_be_bytes());
            }
            Self::Decision { seen, stream, id } => {
                out.push(18);
                out.extend(seen.to_be_bytes());
                put(&mut out, stream);
                transaction(&mut out, id);
            }
            Self::Members { seen, complete } => {
                out.push(8);
                out.extend(seen.to_be_bytes());
                out.push(*complete as u8);
            }
            Self::Change { command, lost } => {
                // Without lost nodes, also for nodes that do not know of them.
                out.push(if lost.is_empty() { 9 } else { 10 });
                if !lost.is_empty() {
                    put_ids(&mut out, lost);
                }
                out.extend(command);
            }
        }
        out
    }

    pub fn decode(bytes: &[u8]) -> Option<Self> {
        let mut input = Input(bytes);
        if input.byte()? != VERSION {
            return None;
        }
        let request = match input.byte()? {
            1 => Self::Submit(std::mem::take(&mut input.0).to_vec()),
            19 => {
                let mut commands = vec![];
                while !input.0.is_empty() {
                    commands.push(input.item()?.to_vec());
                }
                Self::SubmitEach(commands)
            }
            2 => Self::Read {
                seen: input.index()?,
                stream: input.item()?.to_vec(),
                after: input.int()?,
                limit: input.count()?,
            },
            tag @ (3 | 11) => Self::Pending {
                seen: input.index()?,
                stream: input.item()?.to_vec(),
                epoch: input.int()?,
                limit: input.count()?,
                skip: match tag {
                    3 => 0,
                    _ => input.count().filter(|skip| *skip > 0)?,
                },
            },
            4 => Self::Status,
            5 => Self::Renew {
                seen: input.index()?,
                stream: input.item()?.to_vec(),
                epoch: input.int()?,
            },
            6 => Self::Release {
                seen: input.index()?,
                stream: input.item()?.to_vec(),
                epoch: input.int()?,
            },
            7 => Self::Snapshot {
                seen: input.index()?,
                stream: input.item()?.to_vec(),
            },
            17 => Self::InDoubt {
                seen: input.index()?,
                stream: input.item()?.to_vec(),
            },
            20 => Self::Waiting {
                seen: input.index()?,
                tenant: input.text()?,
                after: input.item()?.to_vec(),
                limit: input.count()?,
            },
            18 => Self::Decision {
                seen: input.index()?,
                stream: input.item()?.to_vec(),
                id: input.transaction()?,
            },
            8 => Self::Members {
                seen: input.index()?,
                complete: input.flag()?,
            },
            tag @ (9 | 10) => Self::Change {
                lost: match tag {
                    9 => vec![],
                    _ => input.ids().filter(|lost| !lost.is_empty())?,
                },
                command: std::mem::take(&mut input.0).to_vec(),
            },
            _ => return None,
        };
        input.0.is_empty().then_some(request)
    }
}

impl Response {
    /// `None` for a journal error that is a failure of the node, not an answer.
    pub fn encode(&self) -> Option<Vec<u8>> {
        let mut out = vec![VERSION];
        match self {
            Self::NotLeader => out.push(0),
            Self::Busy => out.push(1),
            Self::Unknown => out.push(2),
            Self::Forbidden => out.push(3),
            Self::Behind => out.push(4),
            Self::Applied { index, outcome } => {
                out.push(5);
                out.extend(index.to_be_bytes());
                match outcome {
                    Outcome::Acquired { epoch, head } => {
                        out.push(0);
                        out.extend(epoch.to_be_bytes());
                        out.extend(head.to_be_bytes());
                    }
                    Outcome::Appended(appended) => {
                        let first = matches!(appended, Appended::Committed(_));
                        out.push(if first { 1 } else { 2 });
                        receipt(&mut out, appended.receipt());
                    }
                    Outcome::AllAppended(appended) => {
                        let first = matches!(appended, AllAppended::Committed(_));
                        out.push(if first { 7 } else { 8 });
                        out.extend((appended.receipts().len() as u32).to_be_bytes());
                        for one in appended.receipts() {
                            receipt(&mut out, one);
                        }
                    }
                    Outcome::Prepared(Preparation::Waiting) => out.push(9),
                    Outcome::Prepared(Preparation::Decided(decision, one)) => {
                        out.push(10);
                        decided(&mut out, *decision, one);
                    }
                    Outcome::Followed(one) => {
                        out.push(11);
                        receipt(&mut out, one);
                    }
                    Outcome::Delivered(found) => out.extend([3, *found as u8]),
                    Outcome::SnapshotSaved => out.push(5),
                    Outcome::MembersChanged => out.push(6),
                    Outcome::Refused(error) => {
                        out.push(4);
                        refusal(&mut out, error)?;
                    }
                }
            }
            Self::Refused(error) => {
                out.push(6);
                refusal(&mut out, error)?;
            }
            Self::Events(events) => {
                out.push(7);
                for one in events {
                    out.extend(one.sequence.to_be_bytes());
                    out.extend(one.epoch.to_be_bytes());
                    out.extend(one.event.kind.to_be_bytes());
                    out.extend(one.event.schema.to_be_bytes());
                    put(&mut out, &one.event.payload);
                }
            }
            Self::Effects(effects) => {
                out.push(8);
                for effect in effects {
                    put(&mut out, effect.operation.as_bytes());
                    out.extend(effect.position.to_be_bytes());
                    put(&mut out, &effect.payload);
                }
            }
            Self::Status(status) => {
                out.extend([9, status.leader as u8]);
                out.extend(status.applied.to_be_bytes());
                out.extend(status.compacted.to_be_bytes());
            }
            Self::Outdated(ids) => {
                out.push(15);
                put_ids(&mut out, ids);
            }
            Self::Full(ids) => {
                out.push(16);
                put_ids(&mut out, ids);
            }
            Self::Each(all) => {
                out.push(19);
                for one in all {
                    put(&mut out, &one.encode()?);
                }
            }
            Self::Held => out.push(10),
            Self::Renewed(left) => {
                out.push(11);
                out.extend(left.to_be_bytes());
            }
            Self::InDoubt(one) => {
                out.extend([17, one.is_some() as u8]);
                if let Some(one) = one {
                    transaction(&mut out, &one.id);
                    put(&mut out, &one.home);
                }
            }
            Self::Waiting(streams) => {
                out.push(20);
                out.extend((streams.len() as u32).to_be_bytes());
                for one in streams {
                    put(&mut out, one);
                }
            }
            Self::Decision(one) => {
                out.extend([18, one.is_some() as u8]);
                if let Some((decision, receipt)) = one {
                    decided(&mut out, *decision, receipt);
                }
            }
            Self::Snapshot(None) => out.push(12),
            Self::Snapshot(Some(snapshot)) => {
                out.push(13);
                out.extend(snapshot.sequence.to_be_bytes());
                out.extend(snapshot.epoch.to_be_bytes());
                out.extend(snapshot.schema.to_be_bytes());
                put(&mut out, &snapshot.state);
            }
            Self::Members(group) => {
                out.extend([14, group.complete as u8]);
                for ids in [&group.voters, &group.wanted] {
                    put_ids(&mut out, ids);
                }
                for peer in &group.added {
                    out.extend(peer.id.to_be_bytes());
                    put(&mut out, peer.peers.as_bytes());
                    put(&mut out, peer.clients.as_bytes());
                    put(&mut out, &peer.cert);
                }
            }
        }
        Some(out)
    }

    pub fn decode(bytes: &[u8]) -> Option<Self> {
        let mut input = Input(bytes);
        if input.byte()? != VERSION {
            return None;
        }
        let response = match input.byte()? {
            0 => Self::NotLeader,
            1 => Self::Busy,
            2 => Self::Unknown,
            3 => Self::Forbidden,
            4 => Self::Behind,
            5 => Self::Applied {
                index: input.index()?,
                outcome: match input.byte()? {
                    0 => Outcome::Acquired {
                        epoch: input.int()?,
                        head: input.int()?,
                    },
                    tag @ (1 | 2) => {
                        let receipt = input.receipt()?;
                        Outcome::Appended(match tag {
                            1 => Appended::Committed(receipt),
                            _ => Appended::Replayed(receipt),
                        })
                    }
                    3 => Outcome::Delivered(input.flag()?),
                    9 => Outcome::Prepared(Preparation::Waiting),
                    10 => {
                        let (decision, receipt) = input.decided()?;
                        Outcome::Prepared(Preparation::Decided(decision, receipt))
                    }
                    11 => Outcome::Followed(input.receipt()?),
                    4 => Outcome::Refused(input.refusal()?),
                    5 => Outcome::SnapshotSaved,
                    6 => Outcome::MembersChanged,
                    tag @ (7 | 8) => {
                        // The count is not trusted; the input bounds it.
                        let receipts = (0..input.count()?).map(|_| input.receipt());
                        let receipts = receipts.collect::<Option<_>>()?;
                        Outcome::AllAppended(match tag {
                            7 => AllAppended::Committed(receipts),
                            _ => AllAppended::Replayed(receipts),
                        })
                    }
                    _ => return None,
                },
            },
            6 => Self::Refused(input.refusal()?),
            7 => {
                let mut events = vec![];
                while !input.0.is_empty() {
                    events.push(Recorded {
                        sequence: input.int()?,
                        epoch: input.int()?,
                        event: Event {
                            kind: input.count()?,
                            schema: input.count()?,
                            payload: input.item()?.to_vec(),
                        },
                    });
                }
                Self::Events(events)
            }
            8 => {
                let mut effects = vec![];
                while !input.0.is_empty() {
                    effects.push(Effect {
                        operation: input.text()?,
                        position: input.int()?,
                        payload: input.item()?.to_vec(),
                    });
                }
                Self::Effects(effects)
            }
            9 => Self::Status(Status {
                leader: input.flag()?,
                applied: input.index()?,
                compacted: input.index()?,
            }),
            19 => {
                let mut all = vec![];
                while !input.0.is_empty() {
                    let one = input.item()?;
                    // None of them has others in it.
                    if one.get(1) == Some(&19) {
                        return None;
                    }
                    all.push(Self::decode(one)?);
                }
                Self::Each(all)
            }
            10 => Self::Held,
            11 => Self::Renewed(input.index()?),
            17 => Self::InDoubt(match input.flag()? {
                true => Some(InDoubt {
                    id: input.transaction()?,
                    home: input.item()?.to_vec(),
                }),
                false => None,
            }),
            20 => Self::Waiting(
                (0..input.count()?)
                    .map(|_| input.item().map(<[u8]>::to_vec))
                    .collect::<Option<_>>()?,
            ),
            18 => Self::Decision(match input.flag()? {
                true => Some(input.decided()?),
                false => None,
            }),
            12 => Self::Snapshot(None),
            13 => Self::Snapshot(Some(Snapshot {
                sequence: input.int()?,
                epoch: input.int()?,
                schema: input.count()?,
                state: input.item()?.to_vec(),
            })),
            15 => Self::Outdated(input.ids()?),
            16 => Self::Full(input.ids()?),
            14 => {
                let mut group = Group {
                    complete: input.flag()?,
                    voters: input.ids()?,
                    wanted: input.ids()?,
                    added: vec![],
                };
                while !input.0.is_empty() {
                    group.added.push(Peer {
                        id: input.index()?,
                        peers: input.text()?,
                        clients: input.text()?,
                        cert: input.item()?.to_vec(),
                    });
                }
                Self::Members(group)
            }
            _ => return None,
        };
        input.0.is_empty().then_some(response)
    }
}

/// Commands of one page of history: an index and a command, again and again.
pub fn encode_history(page: &[(u64, Vec<u8>)]) -> Vec<u8> {
    let mut out = vec![VERSION];
    for (index, command) in page {
        out.extend(index.to_be_bytes());
        put(&mut out, command);
    }
    out
}

pub fn decode_history(bytes: &[u8]) -> Option<Vec<(u64, Vec<u8>)>> {
    let mut input = Input(bytes);
    if input.byte()? != VERSION {
        return None;
    }
    let mut page = vec![];
    while !input.0.is_empty() {
        page.push((input.index()?, input.item()?.to_vec()));
    }
    Some(page)
}

/// The refusals that the journal's contract gives to callers.
pub fn is_refusal(error: &JournalError) -> bool {
    refusal(&mut vec![], error).is_some()
}

fn put_ids(out: &mut Vec<u8>, ids: &[u64]) {
    out.extend((ids.len() as u32).to_be_bytes());
    ids.iter().for_each(|id| out.extend(id.to_be_bytes()));
}

fn receipt(out: &mut Vec<u8>, receipt: &Receipt) {
    out.extend(receipt.head.to_be_bytes());
    out.extend(receipt.events.to_be_bytes());
    put(out, &receipt.reply);
}

fn transaction(out: &mut Vec<u8>, id: &TransactionId) {
    put(out, id.operation.as_bytes());
    out.extend(id.request);
}

fn decided(out: &mut Vec<u8>, decision: Decision, one: &Receipt) {
    out.push((decision == Decision::Committed) as u8);
    receipt(out, one);
}

fn refusal(out: &mut Vec<u8>, error: &JournalError) -> Option<()> {
    let (tag, detail) = match error {
        JournalError::StaleEpoch { current } => (0, *current),
        JournalError::UnknownStream => (1, 0),
        JournalError::SequenceConflict { head } => (2, *head),
        JournalError::OperationConflict => (3, 0),
        JournalError::Limit => (4, 0),
        JournalError::Exhausted => (5, 0),
        JournalError::Members => (6, 0),
        JournalError::Reserved => (8, 0),
        JournalError::NotPrepared => (9, 0),
        // The part, and then why it was refused.
        JournalError::Part { part, .. } => (7, *part as i64),
        _ => return None,
    };
    out.push(tag);
    out.extend(detail.to_be_bytes());
    match error {
        // A part has no parts.
        JournalError::Part { error, .. } if matches!(**error, JournalError::Part { .. }) => None,
        JournalError::Part { error, .. } => refusal(out, error),
        _ => Some(()),
    }
}

fn put(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend((bytes.len() as u32).to_be_bytes());
    out.extend(bytes);
}

struct Input<'a>(&'a [u8]);

impl<'a> Input<'a> {
    fn take(&mut self, length: usize) -> Option<&'a [u8]> {
        let (taken, rest) = self.0.split_at_checked(length)?;
        self.0 = rest;
        Some(taken)
    }
    fn byte(&mut self) -> Option<u8> {
        Some(self.take(1)?[0])
    }
    fn flag(&mut self) -> Option<bool> {
        match self.byte()? {
            0 => Some(false),
            1 => Some(true),
            _ => None,
        }
    }
    fn count(&mut self) -> Option<u32> {
        Some(u32::from_be_bytes(self.take(4)?.try_into().ok()?))
    }
    fn int(&mut self) -> Option<i64> {
        Some(i64::from_be_bytes(self.take(8)?.try_into().ok()?))
    }
    fn index(&mut self) -> Option<u64> {
        Some(u64::from_be_bytes(self.take(8)?.try_into().ok()?))
    }
    fn item(&mut self) -> Option<&'a [u8]> {
        let length = self.count()? as usize;
        self.take(length)
    }
    fn text(&mut self) -> Option<String> {
        String::from_utf8(self.item()?.to_vec()).ok()
    }
    fn ids(&mut self) -> Option<Vec<u64>> {
        // The count is not trusted; the input bounds it.
        (0..self.count()?).map(|_| self.index()).collect()
    }
    fn receipt(&mut self) -> Option<Receipt> {
        Some(Receipt {
            head: self.int()?,
            events: self.int()?,
            reply: self.item()?.to_vec(),
        })
    }
    fn transaction(&mut self) -> Option<TransactionId> {
        Some(TransactionId {
            operation: self.text()?,
            request: self.take(32)?.try_into().ok()?,
        })
    }
    fn decided(&mut self) -> Option<(Decision, Receipt)> {
        let decision = match self.flag()? {
            true => Decision::Committed,
            false => Decision::Cancelled,
        };
        Some((decision, self.receipt()?))
    }
    fn refusal(&mut self) -> Option<JournalError> {
        let (tag, detail) = (self.byte()?, self.int()?);
        if tag == 7 {
            let error = Box::new(self.simple_refusal()?);
            let part = detail.try_into().ok()?;
            return Some(JournalError::Part { part, error });
        }
        refused(tag, detail)
    }
    fn simple_refusal(&mut self) -> Option<JournalError> {
        refused(self.byte()?, self.int()?)
    }
}

fn refused(tag: u8, detail: i64) -> Option<JournalError> {
    Some(match tag {
        0 => JournalError::StaleEpoch { current: detail },
        1 => JournalError::UnknownStream,
        2 => JournalError::SequenceConflict { head: detail },
        3 => JournalError::OperationConflict,
        4 => JournalError::Limit,
        5 => JournalError::Exhausted,
        6 => JournalError::Members,
        8 => JournalError::Reserved,
        9 => JournalError::NotPrepared,
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every shortened copy must be refused, or read as something shorter
    /// that encodes to exactly those bytes.
    fn exact<T>(bytes: &[u8], decode: impl Fn(&[u8]) -> Option<T>, encode: impl Fn(&T) -> Vec<u8>) {
        for length in 0..=bytes.len() {
            if let Some(value) = decode(&bytes[..length]) {
                assert_eq!(encode(&value), &bytes[..length]);
            }
        }
        assert!(decode(bytes).is_some(), "{bytes:?}");
        let mut other = bytes.to_vec();
        other[0] += 1;
        assert!(decode(&other).is_none());
        other = bytes.to_vec();
        other[1] = 99;
        assert!(decode(&other).is_none());
    }

    #[test]
    fn messages_are_read_exactly_as_written() {
        for request in [
            Request::Submit(vec![1, 2, 3]),
            Request::SubmitEach(vec![vec![1, 2, 3], vec![], vec![4]]),
            Request::Read {
                seen: 5,
                stream: vec![9; 7],
                after: 4,
                limit: 3,
            },
            Request::Pending {
                seen: 5,
                stream: vec![9; 7],
                epoch: 4,
                limit: 3,
                skip: 0,
            },
            Request::Pending {
                seen: 5,
                stream: vec![9; 7],
                epoch: 4,
                limit: 3,
                skip: 300,
            },
            Request::Status,
            Request::Renew {
                seen: 5,
                stream: vec![9; 7],
                epoch: 4,
            },
            Request::Release {
                seen: 5,
                stream: vec![9; 7],
                epoch: 4,
            },
            Request::Snapshot {
                seen: 5,
                stream: vec![9; 7],
            },
            Request::Members {
                seen: 5,
                complete: true,
            },
            Request::InDoubt {
                seen: 5,
                stream: vec![9; 7],
            },
            Request::Waiting {
                seen: 5,
                tenant: "tenant-a".into(),
                after: vec![9; 7],
                limit: 64,
            },
            Request::Decision {
                seen: 5,
                stream: vec![9; 7],
                id: TransactionId::new("op", b"r"),
            },
            Request::Change {
                command: vec![1, 2, 3],
                lost: vec![],
            },
            Request::Change {
                command: vec![1, 2, 3],
                lost: vec![4, 5],
            },
        ] {
            exact(&request.encode(), Request::decode, Request::encode);
            assert_eq!(Request::decode(&request.encode()), Some(request));
        }
        let receipt = Receipt {
            head: 8,
            events: 2,
            reply: b"yes".to_vec(),
        };
        let refusals = [
            JournalError::StaleEpoch { current: 7 },
            JournalError::UnknownStream,
            JournalError::SequenceConflict { head: 6 },
            JournalError::OperationConflict,
            JournalError::Limit,
            JournalError::Exhausted,
            JournalError::Members,
            JournalError::Reserved,
            JournalError::NotPrepared,
            JournalError::Part {
                part: 63,
                error: Box::new(JournalError::SequenceConflict { head: 6 }),
            },
        ];
        let mut outcomes = vec![
            Outcome::Acquired { epoch: 4, head: 2 },
            Outcome::Appended(Appended::Committed(receipt.clone())),
            Outcome::AllAppended(AllAppended::Committed(vec![receipt.clone(); 3])),
            Outcome::AllAppended(AllAppended::Replayed(vec![receipt.clone()])),
            Outcome::Appended(Appended::Replayed(receipt.clone())),
            Outcome::Delivered(true),
            Outcome::Prepared(Preparation::Waiting),
            Outcome::Prepared(Preparation::Decided(Decision::Committed, receipt.clone())),
            Outcome::Prepared(Preparation::Decided(Decision::Cancelled, receipt.clone())),
            Outcome::Followed(receipt.clone()),
            Outcome::SnapshotSaved,
            Outcome::MembersChanged,
        ];
        outcomes.extend(refusals.into_iter().map(Outcome::Refused));
        let mut responses = vec![
            Response::NotLeader,
            Response::Busy,
            Response::Unknown,
            Response::Forbidden,
            Response::Behind,
            Response::Outdated(vec![2, 5]),
            Response::Full(vec![1, 2, 5]),
            Response::Refused(JournalError::UnknownStream),
            Response::Events(vec![
                Recorded {
                    sequence: 1,
                    epoch: 2,
                    event: Event {
                        kind: 3,
                        schema: 4,
                        payload: vec![5],
                    },
                };
                2
            ]),
            Response::Effects(vec![
                Effect {
                    operation: "op".into(),
                    position: 1,
                    payload: vec![2],
                };
                2
            ]),
            Response::Status(Status {
                leader: true,
                applied: 9,
                compacted: 3,
            }),
            Response::Held,
            Response::Renewed(5000),
            Response::Snapshot(None),
            Response::Waiting(vec![]),
            Response::Waiting(vec![vec![9; 7], vec![8; 3]]),
            Response::InDoubt(None),
            Response::InDoubt(Some(InDoubt {
                id: TransactionId::new("op", b"r"),
                home: vec![1, 2],
            })),
            Response::Decision(None),
            Response::Decision(Some((Decision::Cancelled, receipt))),
            Response::Snapshot(Some(Snapshot {
                sequence: 9,
                epoch: 8,
                schema: 7,
                state: vec![6],
            })),
            Response::Each(vec![]),
            Response::Each(vec![
                Response::Applied {
                    index: 3,
                    outcome: Outcome::Delivered(true),
                },
                Response::Busy,
            ]),
            Response::Members(Group::default()),
            Response::Members(Group {
                voters: vec![1, 2, 3],
                wanted: vec![1, 2, 6],
                complete: false,
                added: vec![Peer {
                    id: 6,
                    peers: "h:1".into(),
                    clients: "h:2".into(),
                    cert: vec![4, 5],
                }],
            }),
        ];
        responses.extend(
            outcomes
                .into_iter()
                .map(|outcome| Response::Applied { index: 12, outcome }),
        );
        for response in responses {
            let bytes = response.encode().unwrap();
            exact(&bytes, Response::decode, |r| r.encode().unwrap());
            let again = Response::decode(&bytes).unwrap();
            assert_eq!(format!("{again:?}"), format!("{response:?}"));
        }
        let page = vec![(4, vec![1]), (9, vec![2, 3])];
        assert_eq!(decode_history(&encode_history(&page)), Some(page));
    }

    #[test]
    fn several_answers_hold_no_others() {
        let inner = Response::Each(vec![]);
        let bytes = Response::Each(vec![inner]).encode().unwrap();
        assert!(Response::decode(&bytes).is_none());
    }

    #[test]
    fn a_node_failure_is_not_an_answer() {
        let failure = JournalError::CorruptHistory { sequence: 1 };
        assert!(Response::Refused(failure).encode().is_none());
        // Neither is one in a part, or a part of a part.
        let part = |error| JournalError::Part {
            part: 1,
            error: Box::new(error),
        };
        for error in [
            JournalError::CorruptHistory { sequence: 1 },
            part(JournalError::Limit),
        ] {
            assert!(Response::Refused(part(error)).encode().is_none());
        }
    }

    #[test]
    fn frame_lengths_are_checked_before_any_memory_is_used() {
        for length in [0u32, 6, u32::MAX] {
            let bytes = length.to_be_bytes();
            assert!(read_frame(&mut &bytes[..], 5).is_err());
        }
    }
}
