//! Bytes of one replicated command. Every replica must read them the same way,
//! so a changed layout needs a new version number.
use crate::{
    chain, check_limits, members, prepared, several, snapshot, Append, Effect, Event, Part, Peer,
    Result, Snapshot, StreamId, TransactionId,
};

const VERSION: u8 = 1;
/// These two are not about one stream.
const MEMBERS: u8 = 5;
const RESTORED: u8 = 6;
/// This one is about several.
const APPEND_ALL: u8 = 7;
const PREPARE: u8 = 8;
const COMMIT: u8 = 9;
const CANCEL: u8 = 10;

/// The highest `level` that this version can read. A new command, or a new
/// layout of an old one, gets the next number.
pub const LEVEL: u32 = 6;

/// Take ownership of a stream. `expected` is the current epoch, or 0 if there
/// is none. The new epoch is the log index at which this commits, so no two
/// owners can ever get the same one.
pub fn acquire(stream: &StreamId, expected: i64) -> Vec<u8> {
    let mut out = start(1, stream);
    out.extend(expected.to_be_bytes());
    out
}

/// The command form of `Journal::append`.
pub fn append(stream: &StreamId, append: &Append<'_>) -> Result<Vec<u8>> {
    check_limits(append)?;
    let mut out = start(2, stream);
    out.extend(append.epoch.to_be_bytes());
    out.extend(append.expected.to_be_bytes());
    put(&mut out, append.operation.as_bytes());
    out.extend(chain::request(append.request));
    put_change(&mut out, append.receipt, append.events, append.outbox);
    Ok(out)
}

fn put_change(out: &mut Vec<u8>, receipt: &[u8], events: &[Event], outbox: &[Vec<u8>]) {
    put(out, receipt);
    out.extend((events.len() as u32).to_be_bytes());
    for event in events {
        out.extend(event.kind.to_be_bytes());
        out.extend(event.schema.to_be_bytes());
        put(out, &event.payload);
    }
    out.extend((outbox.len() as u32).to_be_bytes());
    for effect in outbox {
        put(out, effect);
    }
}

/// The command form of `Journal::prepare`. Every replica must know it first, see `level`.
pub fn prepare(stream: &StreamId, append: &Append<'_>, home: &[u8]) -> Result<Vec<u8>> {
    prepared::check(append, home)?;
    let id = TransactionId::new(append.operation, append.request);
    let mut out = about(PREPARE, stream, append.epoch, &id);
    out.extend(append.expected.to_be_bytes());
    put(&mut out, home);
    out.extend(change(append));
    Ok(out)
}

/// The command form of `Journal::commit_prepared`.
pub fn commit_prepared(stream: &StreamId, epoch: i64, id: &TransactionId) -> Vec<u8> {
    about(COMMIT, stream, epoch, id)
}

/// The command form of `Journal::cancel`.
pub fn cancel(
    stream: &StreamId,
    epoch: i64,
    id: &TransactionId,
    receipt: &[u8],
) -> Result<Vec<u8>> {
    prepared::check_cancel(&id.operation, receipt)?;
    let mut out = about(CANCEL, stream, epoch, id);
    put(&mut out, receipt);
    Ok(out)
}

fn about(tag: u8, stream: &StreamId, epoch: i64, id: &TransactionId) -> Vec<u8> {
    let mut out = vec![VERSION, tag];
    put(&mut out, &stream.encode());
    out.extend(epoch.to_be_bytes());
    put(&mut out, id.operation.as_bytes());
    out.extend(id.request);
    out
}

/// The receipt, events and outbox entries of an append, as `read_change` reads them.
pub(crate) fn change(append: &Append<'_>) -> Vec<u8> {
    let mut out = vec![];
    put_change(&mut out, append.receipt, append.events, append.outbox);
    out
}

pub(crate) fn read_change(bytes: &[u8]) -> Option<Change<'_>> {
    let mut input = Input(bytes);
    let change = input.change()?;
    input.0.is_empty().then_some(change)
}

/// The command form of `Journal::append_all`. All streams must belong to one tenant.
/// Every replica must know it first, see `level`.
pub fn append_all(operation: &str, request: &[u8], parts: &[Part<'_>]) -> Result<Vec<u8>> {
    let appends: Vec<_> = parts.iter().map(|part| part.append(operation)).collect();
    several::check_all(request.len(), &appends)?;
    let request = chain::request(request);
    let ids: Vec<_> = parts.iter().map(|part| part.stream.encode()).collect();
    several::name(&request, &ids)?;
    let mut out = vec![VERSION, APPEND_ALL];
    put(&mut out, operation.as_bytes());
    out.extend(request);
    out.extend((parts.len() as u32).to_be_bytes());
    for (part, id) in parts.iter().zip(&ids) {
        put(&mut out, id);
        out.extend(part.epoch.to_be_bytes());
        out.extend(part.expected.to_be_bytes());
        put_change(&mut out, part.receipt, part.events, part.outbox);
    }
    Ok(out)
}

/// The command form of `Journal::delivered`.
pub fn delivered(stream: &StreamId, epoch: i64, effect: &Effect) -> Vec<u8> {
    let mut out = start(3, stream);
    out.extend(epoch.to_be_bytes());
    put(&mut out, effect.operation.as_bytes());
    out.extend(effect.position.to_be_bytes());
    out
}

/// The command form of `Journal::save_snapshot`. Every replica must know it
/// first, see `level`.
pub fn save_snapshot(stream: &StreamId, snapshot: &Snapshot) -> Result<Vec<u8>> {
    snapshot::check(snapshot)?;
    let mut out = start(4, stream);
    out.extend(snapshot.sequence.to_be_bytes());
    out.extend(snapshot.epoch.to_be_bytes());
    out.extend(snapshot.schema.to_be_bytes());
    put(&mut out, &snapshot.state);
    Ok(out)
}

/// Add a node to the group, remove one, or both at once. The new node needs an
/// ID higher than any before it. Every replica must know it first, see `level`.
///
/// This says what the group should be. The consensus layer must still bring it
/// about. `check` refuses it, because no stream's owner may do this.
pub fn change_members(add: Option<&Peer>, remove: Option<u64>) -> Result<Vec<u8>> {
    members::check(add, remove)?;
    let mut out = vec![VERSION, MEMBERS];
    out.extend(remove.unwrap_or(0).to_be_bytes());
    if let Some(peer) = add {
        out.extend(peer.id.to_be_bytes());
        put(&mut out, peer.peers.as_bytes());
        put(&mut out, peer.clients.as_bytes());
        put(&mut out, &peer.cert);
    }
    Ok(out)
}

/// The group was restored from a backup, and this is where it goes on. No one can
/// propose it: `check` and `changes` both refuse it.
pub(crate) fn restored() -> Vec<u8> {
    vec![VERSION, RESTORED]
}

/// The stream a command writes to, or `None` if any replica could fail to
/// execute it. One that writes to several gives the first, and all of them belong to
/// the same tenant. Check commands from outside with this before proposing them: a
/// committed command that cannot be read stops every replica for good.
pub fn check(bytes: &[u8]) -> Option<StreamId> {
    let command = decode(bytes)?;
    let stream = match &command {
        Command::Acquire { stream, .. } | Command::Delivered { stream, .. } => stream,
        Command::Snapshot { stream, snapshot } => {
            snapshot::check(snapshot).ok()?;
            stream
        }
        Command::Append {
            stream,
            epoch,
            expected,
            operation,
            receipt,
            events,
            outbox,
            ..
        } => {
            let append = Append {
                epoch: *epoch,
                expected: *expected,
                operation,
                request: &[],
                events,
                receipt,
                outbox,
            };
            check_limits(&append).ok()?;
            stream
        }
        Command::AppendAll {
            operation,
            request,
            parts,
        } => {
            let appends: Vec<_> = parts.iter().map(|part| part.append(operation)).collect();
            several::check_all(0, &appends).ok()?;
            let ids: Vec<_> = parts.iter().map(|part| part.stream).collect();
            several::name(request, &ids).ok()?;
            let streams: Option<Vec<_>> = ids.iter().map(|id| StreamId::decode(id)).collect();
            let streams = streams?;
            let tenant = streams[0].tenant();
            if streams.iter().any(|stream| stream.tenant() != tenant) {
                return None;
            }
            return streams.into_iter().next();
        }
        Command::Prepare {
            operation,
            home,
            part,
            ..
        } => {
            prepared::check(&part.append(operation), home).ok()?;
            part.stream
        }
        Command::Commit {
            stream, operation, ..
        } => {
            prepared::check_cancel(operation, &[]).ok()?;
            stream
        }
        Command::Cancel {
            stream,
            operation,
            receipt,
            ..
        } => {
            prepared::check_cancel(operation, receipt).ok()?;
            stream
        }
        Command::Members { .. } | Command::Restored => return None,
    };
    StreamId::decode(stream)
}

/// What a replica must be able to read for this command, or `None` if this
/// version cannot. One that cannot read a committed command stops. So before a
/// group commits its first command above `Replica::level`, ask all its nodes
/// for their `LEVEL`.
pub fn level(bytes: &[u8]) -> Option<u32> {
    Some(match decode(bytes)? {
        Command::Acquire { .. } | Command::Append { .. } | Command::Delivered { .. } => 1,
        Command::Snapshot { .. } => 2,
        Command::Members { .. } => 3,
        Command::Restored => 4,
        Command::AppendAll { .. } => 5,
        Command::Prepare { .. } | Command::Commit { .. } | Command::Cancel { .. } => 6,
    })
}

/// Whether the command ends a transaction. Let it through also when there is hardly any
/// disk space left: streams wait for it, and it is small.
pub fn finishes(bytes: &[u8]) -> bool {
    let command = decode(bytes);
    matches!(
        command,
        Some(Command::Commit { .. } | Command::Cancel { .. })
    )
}

/// What a command from `change_members` adds and removes, or `None` for others.
pub fn changes(bytes: &[u8]) -> Option<(Option<Peer>, Option<u64>)> {
    match decode(bytes)? {
        Command::Members { add, remove } => Some((add, remove)),
        _ => None,
    }
}

/// Whether the command is an `append` or a `delivered`. Every version can read these,
/// and they ask for nothing but their place in the log.
pub fn is_plain(bytes: &[u8]) -> bool {
    let command = decode(bytes);
    matches!(
        command,
        Some(Command::Append { .. } | Command::Delivered { .. })
    )
}

/// The stream that a command would take ownership of, if that is what it does.
pub fn takes(bytes: &[u8]) -> Option<StreamId> {
    match decode(bytes)? {
        Command::Acquire { stream, .. } => StreamId::decode(stream),
        _ => None,
    }
}

pub(crate) enum Command<'a> {
    Acquire {
        stream: &'a [u8],
        expected: i64,
    },
    Append {
        stream: &'a [u8],
        epoch: i64,
        expected: i64,
        operation: &'a str,
        request: [u8; 32],
        receipt: &'a [u8],
        events: Vec<Event>,
        outbox: Vec<Vec<u8>>,
    },
    Delivered {
        stream: &'a [u8],
        epoch: i64,
        operation: &'a str,
        position: i64,
    },
    Snapshot {
        stream: &'a [u8],
        snapshot: Snapshot,
    },
    Members {
        add: Option<Peer>,
        remove: Option<u64>,
    },
    Prepare {
        operation: &'a str,
        request: [u8; 32],
        home: &'a [u8],
        part: OnePart<'a>,
    },
    Commit {
        stream: &'a [u8],
        epoch: i64,
        operation: &'a str,
        request: [u8; 32],
    },
    Cancel {
        stream: &'a [u8],
        epoch: i64,
        operation: &'a str,
        request: [u8; 32],
        receipt: &'a [u8],
    },
    Restored,
    AppendAll {
        operation: &'a str,
        request: [u8; 32],
        parts: Vec<OnePart<'a>>,
    },
}

/// `Part` as it was read.
pub(crate) struct OnePart<'a> {
    pub stream: &'a [u8],
    epoch: i64,
    expected: i64,
    receipt: &'a [u8],
    events: Vec<Event>,
    outbox: Vec<Vec<u8>>,
}

impl<'a> OnePart<'a> {
    pub fn append<'b>(&'b self, operation: &'b str) -> Append<'b> {
        Append {
            epoch: self.epoch,
            expected: self.expected,
            operation,
            request: &[],
            events: &self.events,
            receipt: self.receipt,
            outbox: &self.outbox,
        }
    }
}

/// `None` means this version does not know the command.
pub(crate) fn decode(bytes: &[u8]) -> Option<Command<'_>> {
    let mut input = Input(bytes);
    if input.take(1)? != [VERSION] {
        return None;
    }
    let tag = input.take(1)?[0];
    if tag == MEMBERS {
        let remove = Some(input.index()?).filter(|id| *id != 0);
        let mut add = None;
        if !input.0.is_empty() {
            add = Some(Peer {
                id: input.index()?,
                peers: input.text()?.into(),
                clients: input.text()?.into(),
                cert: input.item()?.to_vec(),
            });
        }
        members::check(add.as_ref(), remove).ok()?;
        return input
            .0
            .is_empty()
            .then_some(Command::Members { add, remove });
    }
    if tag == RESTORED {
        return input.0.is_empty().then_some(Command::Restored);
    }
    if tag == APPEND_ALL {
        let operation = input.text()?;
        let request = input.take(32)?.try_into().ok()?;
        let mut parts = Vec::new();
        for _ in 0..input.count()? {
            let (stream, epoch, expected) = (input.item()?, input.int()?, input.int()?);
            let (receipt, events, outbox) = input.change()?;
            parts.push(OnePart {
                stream,
                epoch,
                expected,
                receipt,
                events,
                outbox,
            });
        }
        return input.0.is_empty().then_some(Command::AppendAll {
            operation,
            request,
            parts,
        });
    }
    let stream = input.item()?;
    let command = match tag {
        1 => Command::Acquire {
            stream,
            expected: input.int()?,
        },
        2 => {
            let (epoch, expected) = (input.int()?, input.int()?);
            let operation = input.text()?;
            let request = input.take(32)?.try_into().ok()?;
            let (receipt, events, outbox) = input.change()?;
            Command::Append {
                stream,
                epoch,
                expected,
                operation,
                request,
                receipt,
                events,
                outbox,
            }
        }
        3 => Command::Delivered {
            stream,
            epoch: input.int()?,
            operation: input.text()?,
            position: input.int()?,
        },
        PREPARE => {
            let (epoch, operation, request) = input.about()?;
            let (expected, home) = (input.int()?, input.item()?);
            let (receipt, events, outbox) = input.change()?;
            Command::Prepare {
                operation,
                request,
                home,
                part: OnePart {
                    stream,
                    epoch,
                    expected,
                    receipt,
                    events,
                    outbox,
                },
            }
        }
        COMMIT => {
            let (epoch, operation, request) = input.about()?;
            Command::Commit {
                stream,
                epoch,
                operation,
                request,
            }
        }
        CANCEL => {
            let (epoch, operation, request) = input.about()?;
            Command::Cancel {
                stream,
                epoch,
                operation,
                request,
                receipt: input.item()?,
            }
        }
        4 => Command::Snapshot {
            stream,
            snapshot: Snapshot {
                sequence: input.int()?,
                epoch: input.int()?,
                schema: input.count()?,
                state: input.item()?.to_vec(),
            },
        },
        _ => return None,
    };
    input.0.is_empty().then_some(command)
}

fn start(tag: u8, stream: &StreamId) -> Vec<u8> {
    let mut out = vec![VERSION, tag];
    put(&mut out, &stream.encode());
    out
}

fn put(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend((bytes.len() as u32).to_be_bytes());
    out.extend(bytes);
}

struct Input<'a>(&'a [u8]);

/// A receipt, events and outbox entries.
pub(crate) type Change<'a> = (&'a [u8], Vec<Event>, Vec<Vec<u8>>);

impl<'a> Input<'a> {
    fn take(&mut self, length: usize) -> Option<&'a [u8]> {
        let (taken, rest) = self.0.split_at_checked(length)?;
        self.0 = rest;
        Some(taken)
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
    /// An epoch, an operation and the digest of its request.
    fn about(&mut self) -> Option<(i64, &'a str, [u8; 32])> {
        let (epoch, operation) = (self.int()?, self.text()?);
        Some((epoch, operation, self.take(32)?.try_into().ok()?))
    }
    fn change(&mut self) -> Option<Change<'a>> {
        let receipt = self.item()?;
        // Counts are not trusted for allocation; the input bounds them.
        let mut events = Vec::new();
        for _ in 0..self.count()? {
            events.push(Event {
                kind: self.count()?,
                schema: self.count()?,
                payload: self.item()?.to_vec(),
            });
        }
        let mut outbox = Vec::new();
        for _ in 0..self.count()? {
            outbox.push(self.item()?.to_vec());
        }
        Some((receipt, events, outbox))
    }
    fn text(&mut self) -> Option<&'a str> {
        std::str::from_utf8(self.item()?).ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Key, MAX_OPERATION};

    #[test]
    fn every_shortened_or_extended_command_is_refused() {
        let stream = StreamId::new("t", "n", "a", Key::Int(1)).unwrap();
        let event = Event {
            kind: 1,
            schema: 1,
            payload: b"paid".to_vec(),
        };
        let full = Append {
            epoch: 1,
            expected: 0,
            operation: "op",
            request: b"r",
            events: &[event.clone(), event],
            receipt: b"ok",
            outbox: &[b"mail".to_vec()],
        };
        let effect = Effect {
            operation: "op".into(),
            position: 0,
            payload: vec![],
        };
        let snapshot = Snapshot {
            sequence: 2,
            epoch: 1,
            schema: 1,
            state: b"70".to_vec(),
        };
        for good in [
            acquire(&stream, 0),
            append(&stream, &full).unwrap(),
            delivered(&stream, 1, &effect),
            save_snapshot(&stream, &snapshot).unwrap(),
        ] {
            assert!(decode(&good).is_some());
            assert_eq!(takes(&good).is_some(), good == acquire(&stream, 0));
            assert_eq!(check(&good), Some(stream.clone()));
            let snapshots = good == save_snapshot(&stream, &snapshot).unwrap();
            assert_eq!(level(&good), Some(1 + snapshots as u32));
            for length in 0..good.len() {
                assert!(decode(&good[..length]).is_none(), "{length}");
            }
            let mut long = good.clone();
            long.push(0);
            assert!(decode(&long).is_none());
            for (at, value) in [(0, VERSION + 1), (1, 0), (1, 11)] {
                let mut other = good.clone();
                other[at] = value;
                assert!(decode(&other).is_none());
            }
        }
    }

    #[test]
    fn a_change_of_members_is_read_exactly_and_never_from_an_owner() {
        let peer = Peer {
            id: 6,
            peers: "h:1".into(),
            clients: "h:2".into(),
            cert: vec![1, 2],
        };
        for (add, remove) in [(Some(&peer), Some(3)), (Some(&peer), None), (None, Some(3))] {
            let good = change_members(add, remove).unwrap();
            let (a, r) = changes(&good).unwrap();
            assert_eq!((a.as_ref(), r), (add, remove));
            assert!(check(&good).is_none() && takes(&good).is_none());
            assert_eq!(level(&good), Some(3));
            // The first ten bytes can be a whole command that only removes.
            for length in 0..good.len() {
                let short = decode(&good[..length]).is_some();
                assert_eq!(short, length == 10 && remove.is_some(), "{length}");
            }
            let mut long = good.clone();
            long.push(0);
            assert!(decode(&long).is_none());
        }
        let bad = |change: fn(&mut Peer)| {
            let mut peer = peer.clone();
            change(&mut peer);
            change_members(Some(&peer), None).is_err()
        };
        assert!(change_members(None, None).is_err());
        assert!(bad(|p| p.id = 0) && bad(|p| p.id = u64::MAX));
        assert!(bad(|p| p.peers.clear()) && bad(|p| p.clients = "x".repeat(257)));
        assert!(bad(|p| p.cert.clear()) && bad(|p| p.cert = vec![0; 3073]));
        let mut largest = peer.clone();
        largest.peers = "x".repeat(256);
        largest.clients = "x".repeat(256);
        largest.cert = vec![0; 3072];
        assert!(change_members(Some(&largest), Some(1)).unwrap().len() <= 4096);
    }

    #[test]
    fn no_one_can_propose_a_restore() {
        let command = restored();
        assert_eq!(level(&command), Some(4));
        assert!(check(&command).is_none());
        assert!(changes(&command).is_none() && takes(&command).is_none());
        assert!(decode(&[&command[..], &[0]].concat()).is_none());
    }

    #[test]
    fn a_command_beyond_the_limits_is_refused() {
        let stream = StreamId::new("t", "n", "a", Key::Int(1)).unwrap();
        let fine = Append {
            epoch: 1,
            expected: 0,
            operation: "op",
            request: b"r",
            events: &[],
            receipt: b"ok",
            outbox: &[],
        };
        // `append` refuses to build these, so change the bytes.
        let good = append(&stream, &fine).unwrap();
        let at = good.windows(6).position(|w| w == b"\0\0\0\x02op").unwrap();
        let mut unnamed = good.clone();
        unnamed.splice(at..at + 6, [0; 4]);
        assert!(decode(&unnamed).is_some() && check(&unnamed).is_none());
        let mut negative = good.clone();
        negative[at - 8] = 0x80;
        assert!(decode(&negative).is_some() && check(&negative).is_none());
        let event = [0; 12];
        let mut many = good[..good.len() - 8].to_vec();
        many.extend(257u32.to_be_bytes());
        many.extend(event.repeat(257));
        many.extend([0; 4]);
        assert!(decode(&many).is_some() && check(&many).is_none());
        let nothing = Snapshot {
            sequence: 1,
            epoch: 1,
            schema: 1,
            state: vec![],
        };
        let mut early = save_snapshot(&stream, &nothing).unwrap();
        let at = early.len() - 17;
        early[at] = 0;
        assert!(decode(&early).is_some() && check(&early).is_none());
        // A stream that is not one.
        let mut lost = acquire(&stream, 0);
        lost[6] = 2;
        assert!(decode(&lost).is_some() && check(&lost).is_none());
    }

    #[test]
    fn a_command_for_several_streams_is_read_exactly_and_from_one_tenant() {
        let stream = |tenant: &str, key| StreamId::new(tenant, "n", "a", Key::Int(key)).unwrap();
        let (a, b, other) = (stream("t", 1), stream("t", 2), stream("u", 3));
        let events = [Event {
            kind: 1,
            schema: 1,
            payload: b"paid".to_vec(),
        }];
        let outbox = [b"mail".to_vec()];
        let part = |stream| Part {
            stream,
            epoch: 1,
            expected: 0,
            events: &events,
            receipt: b"ok",
            outbox: &outbox,
        };
        let good = append_all("op", b"r", &[part(&b), part(&a)]).unwrap();
        assert_eq!(check(&good), Some(b.clone()));
        assert_eq!(level(&good), Some(5));
        assert!(takes(&good).is_none() && changes(&good).is_none());
        for length in 0..good.len() {
            assert!(decode(&good[..length]).is_none(), "{length}");
        }
        assert!(decode(&[&good[..], &[0]].concat()).is_none());
        // These can be written down, but no node proposes them.
        let mixed = append_all("op", b"r", &[part(&a), part(&other)]).unwrap();
        assert!(decode(&mixed).is_some() && check(&mixed).is_none());
        let id = a.encode();
        let at = good.windows(id.len()).position(|w| w == id).unwrap();
        let mut twice = good.clone();
        twice[at..at + id.len()].copy_from_slice(&b.encode());
        assert!(decode(&twice).is_some() && check(&twice).is_none());
        let mut lost = good.clone();
        lost[at] ^= 0xff;
        assert!(check(&lost).is_none());
        let mut none = good[..40].to_vec();
        none.extend([0; 4]);
        assert!(decode(&none).is_some() && check(&none).is_none());
        for parts in [&[][..], &[part(&a), part(&a)]] {
            assert!(append_all("op", b"r", parts).is_err());
        }
    }

    #[test]
    fn only_exact_stream_bytes_are_read() {
        for key in [Key::Int(-4), Key::Text("4".into())] {
            let stream = StreamId::new("t", "n", "a", key).unwrap();
            let bytes = stream.encode();
            assert_eq!(StreamId::decode(&bytes), Some(stream));
            for length in 0..bytes.len() {
                assert_eq!(StreamId::decode(&bytes[..length]), None);
            }
            assert_eq!(StreamId::decode(&[&bytes[..], &[0]].concat()), None);
        }
    }

    #[test]
    fn commands_of_a_transaction_are_read_exactly() {
        let stream = StreamId::new("t", "n", "a", Key::Int(1)).unwrap();
        let id = TransactionId::new("op", b"r");
        let events = [Event {
            kind: 1,
            schema: 1,
            payload: b"paid".to_vec(),
        }];
        let append = Append {
            epoch: 1,
            expected: 0,
            operation: "op",
            request: b"r",
            events: &events,
            receipt: b"ok",
            outbox: &[b"mail".to_vec()],
        };
        for good in [
            prepare(&stream, &append, b"home").unwrap(),
            commit_prepared(&stream, 1, &id),
            cancel(&stream, 1, &id, b"no").unwrap(),
        ] {
            assert_eq!(check(&good), Some(stream.clone()));
            assert_eq!(level(&good), Some(LEVEL));
            assert!(takes(&good).is_none() && changes(&good).is_none());
            for length in 0..good.len() {
                assert!(decode(&good[..length]).is_none(), "{length}");
            }
            assert!(decode(&[&good[..], &[0]].concat()).is_none());
        }
        assert!(!finishes(&prepare(&stream, &append, b"home").unwrap()));
        assert!(finishes(&commit_prepared(&stream, 1, &id)));
        assert!(finishes(&cancel(&stream, 1, &id, b"no").unwrap()));
        // No node proposes one with an operation that no stream can store.
        let long = TransactionId::new(&"x".repeat(MAX_OPERATION + 1), b"r");
        assert!(check(&commit_prepared(&stream, 1, &long)).is_none());
        assert!(cancel(&stream, 1, &long, b"no").is_err());
        let stored = change(&append);
        let (receipt, read, outbox) = read_change(&stored).unwrap();
        assert_eq!((receipt, &read[..]), (&b"ok"[..], &events[..]));
        assert_eq!(outbox, append.outbox);
        assert!(read_change(&[&stored[..], &[0]].concat()).is_none());
    }
}
