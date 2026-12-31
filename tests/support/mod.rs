#![allow(dead_code)]
use atto_eventlog::{Append, Event, Key, StreamId};

pub fn stream(key: i64) -> StreamId {
    StreamId::new("tenant", "bank", "account", Key::Int(key)).unwrap()
}

pub fn event(payload: &[u8]) -> Event {
    Event {
        kind: 1,
        schema: 1,
        payload: payload.to_vec(),
    }
}

/// An append whose request and receipt are the operation ID itself.
pub fn append<'a>(
    epoch: i64,
    expected: i64,
    operation: &'a str,
    events: &'a [Event],
) -> Append<'a> {
    Append {
        epoch,
        expected,
        operation,
        request: operation.as_bytes(),
        events,
        receipt: operation.as_bytes(),
        outbox: &[],
    }
}
