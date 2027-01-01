//! Owners compete for streams while nodes are killed, frozen, cut off and replaced.
//! `ATTO_CHAOS_SECONDS` sets the length. Processes, clocks and Raft's election
//! delays are real, so a seed repeats the faults but not the exact run.
mod support;

use atto_eventlog::Error as JournalError;
use atto_eventlog_net::{Error, Stream};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};
use support::*;

const ALL: [u64; 5] = [1, 2, 3, 4, 5];
const STREAMS: i64 = 4;
const RIVALS: u64 = 2;

#[test]
fn node_process() {
    support::node_process();
}

#[derive(Default)]
struct Told {
    /// Where the journal said each operation is.
    acknowledged: BTreeMap<String, i64>,
    unknown: usize,
    replaced: usize,
}

struct Random(u64);

impl Random {
    fn below(&mut self, limit: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9e3779b97f4a7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
        (z ^ (z >> 31)) % limit
    }
}

/// Take the stream, write until someone else takes it, and start again.
fn compete(mut owner: Stream, name: &str, stop: &AtomicBool) -> Told {
    owner.client.patience = Duration::from_secs(4);
    let (mut told, mut next) = (Told::default(), 0);
    while !stop.load(Ordering::Acquire) {
        let Ok((epoch, mut head)) = owner.take() else {
            continue;
        };
        loop {
            if stop.load(Ordering::Acquire) {
                return told;
            }
            let operation = format!("{name}-{next}");
            next += 1;
            match add(&mut owner, epoch, head, &operation) {
                Ok(done) => {
                    head = done.receipt().head;
                    assert_eq!(done.receipt().reply, operation.as_bytes());
                    told.acknowledged.insert(operation, head);
                }
                Err(Error::Refused(JournalError::StaleEpoch { current })) => {
                    assert!(current > epoch);
                    told.replaced += 1;
                    // Let the other one get some work done.
                    thread::sleep(Duration::from_millis(400));
                    break;
                }
                Err(Error::Unknown | Error::Unavailable) => {
                    told.unknown += 1;
                    break;
                }
                Err(other) => panic!("{name}: {other:?}"),
            }
        }
    }
    told
}

fn disturb(
    cluster: &mut Cluster,
    random: &mut Random,
    until: Instant,
) -> (BTreeMap<&'static str, u32>, Vec<u64>) {
    let mut done = BTreeMap::new();
    let mut group = ALL.to_vec();
    while Instant::now() < until {
        let first = random.below(5) as usize;
        let id = group[first];
        let second = group[(first + 1 + random.below(4) as usize) % 5];
        let pause = Duration::from_millis(200 + random.below(2500));
        let kind = match random.below(6) {
            0 | 1 => {
                // Sometimes two at once, which leaves the smallest majority.
                let ids = &[id, second][..1 + random.below(2) as usize];
                ids.iter().for_each(|id| cluster.kill(*id));
                thread::sleep(pause);
                ids.iter().for_each(|id| cluster.start(*id));
                "killed"
            }
            2 => {
                cluster.signal(id, "STOP");
                thread::sleep(pause);
                cluster.signal(id, "CONT");
                "frozen"
            }
            3 => {
                cluster.split(&[id, second], false);
                thread::sleep(pause);
                cluster.split(&[id, second], true);
                "cut off"
            }
            4 => {
                // For good, in the middle of everything, and maybe the leader. The
                // last change may still be going on.
                if random.below(2) == 0 {
                    cluster.kill(id);
                }
                let peers: Vec<u64> = group.iter().copied().filter(|one| *one != id).collect();
                let new = cluster.create(&peers);
                let mut admin = cluster.admin();
                admin.change(Some(&new), Some(id)).unwrap();
                group[first] = new.id;
                if random.below(2) == 0 {
                    // Lose another one before the group is complete.
                    cluster.kill(second);
                    thread::sleep(pause);
                    cluster.start(second);
                }
                group.sort();
                cluster.becomes(&group);
                if cluster.running(id) {
                    cluster.kill(id);
                }
                "replaced"
            }
            _ => {
                // No majority at all: nothing may be acknowledged falsely.
                cluster.split(&[id, second], false);
                let third = *group.iter().find(|n| ![id, second].contains(n)).unwrap();
                cluster.kill(third);
                thread::sleep(pause);
                cluster.start(third);
                cluster.split(&[id, second], true);
                "no majority"
            }
        };
        *done.entry(kind).or_insert(0) += 1;
        thread::sleep(Duration::from_millis(random.below(1200)));
    }
    (done, group)
}

#[test]
fn every_acknowledged_write_survives_and_histories_agree() {
    let seconds = std::env::var("ATTO_CHAOS_SECONDS").map_or(20, |s| s.parse().unwrap());
    let seed = std::env::var("ATTO_CHAOS_SEED").map_or(1, |s| s.parse().unwrap());
    let mut cluster = Cluster::new(&["acme"], 32);
    let stop = AtomicBool::new(false);
    let owners: Vec<_> = (0..STREAMS)
        .flat_map(|key| (0..RIVALS).map(move |rival| (key, rival)))
        .map(|(key, rival)| (key, format!("{key}{rival}"), cluster.stream("acme", key)))
        .collect();
    let ((faults, group), told) = thread::scope(|scope| {
        let threads: Vec<_> = owners
            .into_iter()
            .map(|(key, name, owner)| {
                let stop = &stop;
                (key, scope.spawn(move || compete(owner, &name, stop)))
            })
            .collect();
        let end = Stop(&stop);
        let until = Instant::now() + Duration::from_secs(seconds);
        let faults = disturb(&mut cluster, &mut Random(seed), until);
        drop(end);
        let told: Vec<(i64, Told)> = threads
            .into_iter()
            .map(|(key, thread)| (key, thread.join().unwrap()))
            .collect();
        (faults, told)
    });

    // Everything works again, and one more owner sees the end of each stream.
    let mut ends = vec![];
    for key in 0..STREAMS {
        let mut last = cluster.stream("acme", key);
        let (_, head) = last.take().unwrap();
        ends.push((head, last.client.seen()));
    }
    let seen = ends.iter().map(|(_, seen)| *seen).max().unwrap();
    let mut installs = 0;
    for id in group.iter().copied() {
        assert!(cluster.running(id), "node {id} stopped");
        cluster.reaches(id, seen);
        installs += cluster.dir(id).join("history.part").exists() as u32;
    }
    let (mut total, mut acknowledged) = (0, 0);
    for key in 0..STREAMS {
        let histories = group.iter().map(|id| {
            let mut one = Stream::new(cluster.client_of("acme", *id), stream("acme", key));
            // Checks sequence numbers and digests on the way.
            payloads(&mut one)
        });
        let mut histories: Vec<_> = histories.collect();
        let history = std::mem::take(&mut histories[0]);
        for other in &histories[1..] {
            assert_eq!(*other, history);
        }
        assert_eq!(history.len() as i64, ends[key as usize].0);
        let places: BTreeMap<&String, i64> = history.iter().zip(1..).collect();
        assert_eq!(places.len(), history.len(), "an operation is there twice");
        for (_, told) in told.iter().filter(|(of, _)| *of == key) {
            for (operation, place) in &told.acknowledged {
                assert_eq!(places.get(operation), Some(place), "{operation}");
            }
            acknowledged += told.acknowledged.len();
        }
        total += history.len();
    }
    // Enough for one piece of 256 commands, whenever a node looked for the last time.
    let mut least = 0;
    if total > 32 + 2 * 256 {
        least = group
            .iter()
            .map(|id| pieces(&cluster.dir(*id)))
            .min()
            .unwrap();
        assert!(least > 0, "a node did not compress its old commands");
    }
    let sum = |pick: fn(&Told) -> usize| told.iter().map(|(_, t)| pick(t)).sum::<usize>();
    eprintln!(
        "{faults:?}; {total} events, {acknowledged} acknowledged, {} unknown, {} times replaced, {installs} nodes copied history, at least {least} pieces",
        sum(|t| t.unknown),
        sum(|t| t.replaced)
    );
    assert!(acknowledged > 0);
}

/// How many pieces of compressed commands the node has.
fn pieces(dir: &std::path::Path) -> i64 {
    let db = rusqlite::Connection::open(dir.join("journal.db")).unwrap();
    let count = |sql| db.query_row(sql, [], |r| r.get(0)).unwrap();
    match count("PRAGMA user_version") {
        3 => count("SELECT count(*) FROM pieces"),
        _ => 0,
    }
}
