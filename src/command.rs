//! Bytes of one replicated command. Every replica must read them the same way,
//! so a changed layout needs a new version number.
use crate::{chain, check_limits, snapshot, Append, Effect, Event, Result, Snapshot, StreamId};

const VERSION: u8 = 1;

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
    put(&mut out, append.receipt);
    out.extend((append.events.len() as u32).to_be_bytes());
    for event in append.events {
        out.extend(event.kind.to_be_bytes());
        out.extend(event.schema.to_be_bytes());
        put(&mut out, &event.payload);
    }
    out.extend((append.outbox.len() as u32).to_be_bytes());
    for effect in append.outbox {
        put(&mut out, effect);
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

/// The command form of `Journal::save_snapshot`. Update every replica to a
/// version that knows this command before any owner uses it.
pub fn save_snapshot(stream: &StreamId, snapshot: &Snapshot) -> Result<Vec<u8>> {
    snapshot::check(snapshot)?;
    let mut out = start(4, stream);
    out.extend(snapshot.sequence.to_be_bytes());
    out.extend(snapshot.epoch.to_be_bytes());
    out.extend(snapshot.schema.to_be_bytes());
    put(&mut out, &snapshot.state);
    Ok(out)
}

/// The stream a command writes to, or `None` if any replica could fail to
/// execute it. Check commands from outside with this before proposing them: a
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
    };
    StreamId::decode(stream)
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
}

/// `None` means this version does not know the command.
pub(crate) fn decode(bytes: &[u8]) -> Option<Command<'_>> {
    let mut input = Input(bytes);
    if input.take(1)? != [VERSION] {
        return None;
    }
    let tag = input.take(1)?[0];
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
            let receipt = input.item()?;
            // Counts are not trusted for allocation; the input bounds them.
            let mut events = Vec::new();
            for _ in 0..input.count()? {
                events.push(Event {
                    kind: input.count()?,
                    schema: input.count()?,
                    payload: input.item()?.to_vec(),
                });
            }
            let mut outbox = Vec::new();
            for _ in 0..input.count()? {
                outbox.push(input.item()?.to_vec());
            }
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
    fn item(&mut self) -> Option<&'a [u8]> {
        let length = self.count()? as usize;
        self.take(length)
    }
    fn text(&mut self) -> Option<&'a str> {
        std::str::from_utf8(self.item()?).ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Key;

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
            for length in 0..good.len() {
                assert!(decode(&good[..length]).is_none(), "{length}");
            }
            let mut long = good.clone();
            long.push(0);
            assert!(decode(&long).is_none());
            for (at, value) in [(0, VERSION + 1), (1, 0), (1, 5)] {
                let mut other = good.clone();
                other[at] = value;
                assert!(decode(&other).is_none());
            }
        }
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
}
