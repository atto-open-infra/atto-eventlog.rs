//! Faults that a test can cause while its clients work.
use super::Cluster;
use std::collections::BTreeMap;
use std::thread;
use std::time::{Duration, Instant};

const ALL: [u64; 5] = [1, 2, 3, 4, 5];

pub struct Random(pub u64);

impl Random {
    pub fn below(&mut self, limit: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9e3779b97f4a7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
        (z ^ (z >> 31)) % limit
    }
}

/// Returns what was done how often, and the nodes of the group at the end.
pub fn disturb(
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
