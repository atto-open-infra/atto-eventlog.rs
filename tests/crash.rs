//! Kill a real writer process, then recover as a new owner.
mod support;
use atto_eventlog::*;
use std::io::{BufRead, BufReader};
use std::process::{Command, Stdio};
use support::{append, event, stream};

const PATH: &str = "ATTO_JOURNAL_CRASH_PATH";
const EPOCH: &str = "ATTO_JOURNAL_CRASH_EPOCH";

/// Not a test by itself: the parent runs this binary again as the writer.
#[test]
fn writer_process() {
    let Ok(path) = std::env::var(PATH) else {
        return;
    };
    let epoch: i64 = std::env::var(EPOCH).unwrap().parse().unwrap();
    let s = stream(1);
    let mut j = Journal::open(path).unwrap();
    let mut head = j.fence(&s, epoch).unwrap();
    loop {
        let operation = format!("e{epoch}-h{head}");
        let batch = [event(&head.to_be_bytes()), event(b"second")];
        let outbox = [operation.clone().into_bytes()];
        let mut request = append(epoch, head, &operation, &batch);
        request.outbox = &outbox;
        head = j.append(&s, request).unwrap().receipt().head;
        println!("ACK {operation} {head}");
    }
}

#[test]
fn every_acknowledged_batch_survives_a_killed_writer() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("journal.db");
    let s = stream(1);
    let mut acknowledged = Vec::new();
    let rounds = 8;
    for epoch in 1..=rounds {
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["writer_process", "--exact", "--nocapture"])
            .env(PATH, &path)
            .env(EPOCH, epoch.to_string())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        let mut note = |line: String| {
            // The harness may print its own text before the first ACK.
            if let Some(at) = line.find("ACK ") {
                let mut words = line[at + 4..].split(' ');
                let operation = words.next().unwrap().to_string();
                acknowledged.push((operation, words.next().unwrap().parse::<i64>().unwrap()));
                return 1;
            }
            0
        };
        let mut seen = 0;
        while seen < 3 * epoch {
            seen += note(lines.next().unwrap().unwrap());
        }
        // SIGKILL on Unix. The writer is somewhere inside its loop.
        child.kill().unwrap();
        assert!(!child.wait().unwrap().success());
        // Replies already in the pipe were given before the kill.
        for line in lines.map_while(|l| l.ok()) {
            if line.contains("ACK ") && line.split(' ').count() >= 3 {
                note(line);
            }
        }
    }
    let owner = rounds + 1;
    let mut j = Journal::open(&path).unwrap();
    let head = j.fence(&s, owner).unwrap();
    let mut history = Vec::new();
    loop {
        let page = j.read(&s, history.len() as i64, 7).unwrap();
        if page.is_empty() {
            break;
        }
        history.extend(page);
    }
    assert_eq!(history.len() as i64, head);
    // Batches are whole, and each was decided against the head before it.
    for batch in history.chunks(2) {
        assert_eq!(
            batch[0].event.payload,
            (batch[0].sequence - 1).to_be_bytes()
        );
        assert_eq!(batch[1].event.payload, b"second");
        assert_eq!(batch[0].epoch, batch[1].epoch);
    }
    for (operation, head) in &acknowledged {
        let receipt = j.resolve(&s, owner, operation, operation.as_bytes());
        assert_eq!(receipt.unwrap().unwrap().head, *head, "{operation}");
    }
    // A kill can hide at most one reply per writer.
    let committed = history.len() / 2;
    assert!(committed >= acknowledged.len());
    assert!(committed <= acknowledged.len() + rounds as usize);
    assert_eq!(
        j.pending(&s, owner, MAX_PAGE).unwrap().len(),
        committed.min(1024)
    );
}
