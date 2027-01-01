//! SHA-256 digest chain. It detects altered, missing or reordered events.
//! It cannot detect someone restoring an older copy of the whole file.
use crate::{Event, Snapshot};
use sha2::{Digest, Sha256};

pub fn genesis(stream: &[u8]) -> [u8; 32] {
    finish(b"atto-journal-genesis-v1\0", &[stream])
}

pub fn request(bytes: &[u8]) -> [u8; 32] {
    finish(b"atto-journal-request-v1\0", &[bytes])
}

/// A request, given by its digest, that changes all these streams together. `streams` is sorted.
pub fn request_to_all(request: &[u8; 32], streams: &[&[u8]]) -> [u8; 32] {
    let mut parts = vec![&request[..]];
    parts.extend(streams);
    finish(b"atto-journal-request-to-all-v1\0", &parts)
}

/// The same request, cancelled for good.
pub fn cancelled(request: &[u8; 32]) -> [u8; 32] {
    finish(b"atto-journal-cancelled-v1\0", &[request])
}

/// A change that waits for a decision.
pub fn promise(
    stream: &[u8],
    operation: &str,
    request: &[u8; 32],
    expected: i64,
    home: &[u8],
    change: &[u8],
) -> [u8; 32] {
    let expected = expected.to_be_bytes();
    let parts = [
        stream,
        operation.as_bytes(),
        request,
        &expected,
        home,
        change,
    ];
    finish(b"atto-journal-promise-v1\0", &parts)
}

/// The previous digest already binds the stream and every earlier event.
pub fn event(
    previous: &[u8; 32],
    sequence: i64,
    epoch: i64,
    operation: &str,
    event: &Event,
) -> [u8; 32] {
    finish(
        b"atto-journal-event-v1\0",
        &[
            previous,
            &sequence.to_be_bytes(),
            &epoch.to_be_bytes(),
            operation.as_bytes(),
            &event.kind.to_be_bytes(),
            &event.schema.to_be_bytes(),
            &event.payload,
        ],
    )
}

/// `event` is the digest of the event that the snapshot follows.
pub fn snapshot(event: &[u8; 32], snapshot: &Snapshot) -> [u8; 32] {
    finish(
        b"atto-journal-snapshot-v1\0",
        &[
            event,
            &snapshot.sequence.to_be_bytes(),
            &snapshot.epoch.to_be_bytes(),
            &snapshot.schema.to_be_bytes(),
            &snapshot.state,
        ],
    )
}

fn finish(domain: &[u8], parts: &[&[u8]]) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(domain);
    for part in parts {
        hash.update((part.len() as u64).to_be_bytes());
        hash.update(part);
    }
    hash.finalize().into()
}

/// Start of a replica group's command history.
pub fn group(name: &str) -> [u8; 32] {
    finish(b"atto-journal-group-v1\0", &[name.as_bytes()])
}

/// So that damage to the head of a backup is found too.
pub fn backup(group: &str, index: u64, digest: &[u8; 32]) -> [u8; 32] {
    finish(
        b"atto-journal-backup-v1\0",
        &[group.as_bytes(), &index.to_be_bytes(), digest],
    )
}

pub fn commit(previous: &[u8; 32], index: u64, command: &[u8]) -> [u8; 32] {
    finish(
        b"atto-journal-commit-v1\0",
        &[previous, &index.to_be_bytes(), command],
    )
}
