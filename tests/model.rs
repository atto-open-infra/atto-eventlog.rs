//! Seeded random calls checked against a plain in-memory model.
mod support;
use atto_eventlog::*;
use std::collections::BTreeMap;
use support::{append, event, stream};

struct Lcg(u64);
impl Lcg {
    fn pick(&mut self, n: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (self.0 >> 33) % n
    }
}

#[derive(Default)]
struct Model {
    epoch: i64,
    events: Vec<(i64, Vec<u8>)>,
    operations: BTreeMap<String, i64>,
}

#[test]
fn random_histories_match_the_model() {
    let mut reached = [0u32; 6];
    for seed in 1..=12 {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("journal.db");
        let mut j = Journal::open(&path).unwrap();
        let mut random = Lcg(seed);
        let mut models: [Model; 2] = Default::default();
        for _ in 0..150 {
            let which = random.pick(2) as usize;
            let (s, m) = (stream(which as i64), &mut models[which]);
            let head = m.events.len() as i64;
            // Mostly the right epoch and head, sometimes one off.
            let epoch = m.epoch + [0, 0, 0, 0, -1, 1][random.pick(6) as usize];
            match random.pick(8) {
                0 => {
                    let fenced = j.fence(&s, epoch);
                    if epoch < 1 {
                        assert!(matches!(fenced, Err(Error::Limit)));
                    } else if epoch < m.epoch {
                        assert!(matches!(fenced, Err(Error::StaleEpoch { .. })));
                    } else {
                        assert_eq!(fenced.unwrap(), head);
                        m.epoch = epoch;
                    }
                }
                1 => j = Journal::open(&path).unwrap(),
                _ => {
                    let expected = (head + [0, 0, 0, -1, 1][random.pick(5) as usize]).max(0);
                    let name = format!("op{}", random.pick(40));
                    let batch: Vec<_> = (0..random.pick(4))
                        .map(|_| event(&random.pick(1000).to_be_bytes()))
                        .collect();
                    let result = j.append(&s, append(epoch, expected, &name, &batch));
                    let case = if m.epoch == 0 {
                        assert!(matches!(result, Err(Error::UnknownStream)));
                        0
                    } else if epoch != m.epoch {
                        assert!(matches!(result, Err(Error::StaleEpoch { .. })));
                        1
                    } else if let Some(&original) = m.operations.get(&name) {
                        assert!(matches!(result, Ok(Appended::Replayed(r)) if r.head == original));
                        2
                    } else if expected != head {
                        assert!(matches!(result, Err(Error::SequenceConflict { .. })));
                        3
                    } else {
                        let end = head + batch.len() as i64;
                        assert!(matches!(result, Ok(Appended::Committed(r)) if r.head == end));
                        m.operations.insert(name, end);
                        let empty = batch.is_empty();
                        m.events
                            .extend(batch.into_iter().map(|e| (epoch, e.payload)));
                        if empty {
                            4
                        } else {
                            5
                        }
                    };
                    reached[case] += 1;
                }
            }
        }
        for (which, m) in models.iter().enumerate().filter(|(_, m)| m.epoch > 0) {
            let page = j.read(&stream(which as i64), 0, MAX_PAGE).unwrap();
            let stored: Vec<_> = page
                .into_iter()
                .map(|r| (r.epoch, r.event.payload))
                .collect();
            assert_eq!(stored, m.events, "seed {seed}");
        }
    }
    assert!(reached.iter().all(|n| *n > 0), "{reached:?}");
}
