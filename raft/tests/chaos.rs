//! Random loss, duplication, reordering, partitions and crashes, while nodes are
//! replaced, with owners that compete for the same streams and retry when they hear nothing.
mod support;
use atto_eventlog::command;
use atto_eventlog_raft::Ticket;
use std::collections::{BTreeMap, BTreeSet};
use support::{add, stream, Cluster};

struct Lcg(u64);
impl Lcg {
    fn pick(&mut self, n: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (self.0 >> 33) % n
    }
    fn one_in(&mut self, n: u64) -> bool {
        self.pick(n) == 0
    }
}

/// Sends one operation until it hears the answer, under one ID.
struct Owner {
    name: char,
    stream: i64,
    held: Option<(i64, i64)>,
    waiting: Option<(Ticket, u64)>,
    number: u64,
}

impl Owner {
    fn operation(&self) -> String {
        format!("{}{}", self.name, self.number)
    }
}

fn number_after(text: &str, label: &str) -> i64 {
    let rest = &text[text.find(label).unwrap() + label.len()..];
    let end = rest.find(|c: char| !c.is_ascii_digit()).unwrap();
    rest[..end].parse().unwrap()
}

fn steps() -> u64 {
    std::env::var("ATTO_CHAOS_STEPS").map_or(2000, |n| n.parse().unwrap())
}

fn run(seed: u64) {
    let mut random = Lcg(seed);
    let mut c = Cluster::new(12);
    let mut owners: Vec<_> = "abcd"
        .chars()
        .enumerate()
        .map(|(n, name)| Owner {
            name,
            stream: n as i64 % 2,
            held: None,
            waiting: None,
            number: 1,
        })
        .collect();
    let mut answered: BTreeMap<(i64, String), i64> = BTreeMap::new();
    let (mut changes, mut crashes, mut cuts, mut refusals, mut replays) = (0, 0, 0, 0, 0);
    for step in 0..steps() {
        // The network: any waiting message may be next, lost or repeated.
        for _ in 0..3 {
            if !c.queue.is_empty() {
                let at = random.pick(c.queue.len() as u64) as usize;
                let m = c.queue.swap_remove_back(at).unwrap();
                if random.one_in(20) {
                    c.queue.push_back(m.clone());
                }
                if random.one_in(15) {
                    c.lose(&m);
                } else {
                    c.deliver(m);
                }
            }
        }
        if step % 3 == 0 {
            let id = random.pick(c.nodes.len() as u64) + 1;
            if c.up(id) {
                c.node(id).tick();
                c.work(id);
            }
        }
        // Chance may leave out a cut or a crash. Then the second half brings one.
        let late = step > steps() / 2;
        if random.one_in(300) || (late && cuts == 0) {
            c.cut = c.ids().filter(|_| random.one_in(3)).collect();
            cuts += 1;
        } else if random.one_in(150) {
            c.cut.clear();
        }
        let id = random.pick(c.nodes.len() as u64) + 1;
        if !c.up(id) {
            if random.one_in(25) {
                c.start(id);
            }
        } else if random.one_in(400) || (late && crashes == 0) {
            // Stop between any two steps of the node's work.
            let keep = c.keep;
            match random.pick(3) {
                0 => drop(c.node(id).flush().unwrap()),
                1 => {
                    c.node(id).flush().unwrap();
                    for one in c.node(id).apply().unwrap() {
                        c.record(one.at, &one.outcome);
                    }
                }
                _ => {
                    c.work(id);
                    c.node(id).compact(keep).unwrap();
                }
            }
            if random.one_in(2) {
                c.power_loss(id);
            } else {
                c.crash(id);
            }
            crashes += 1;
        }
        let Some(leader) = c.ids().find(|id| c.up(*id) && c.node(*id).leader()) else {
            continue;
        };
        if random.one_in(300) {
            // Add, remove or replace, also while the last change still goes on.
            let wanted = c.node(leader).replica().members().unwrap().wanted;
            let old = *wanted
                .iter()
                .nth(random.pick(wanted.len() as u64) as usize)
                .unwrap();
            let (add, remove) = match random.pick(4) {
                0 if wanted.len() < 7 => (Some(c.create()), None),
                1 if wanted.len() > 3 => (None, Some(old)),
                _ => (Some(c.create()), Some(old)),
            };
            if c.node(leader).propose(Cluster::change(add, remove)).is_ok() {
                c.work(leader);
                changes += 1;
            }
        }
        // One owner acts.
        let who = random.pick(4) as usize;
        let o = &mut owners[who];
        let s = stream(o.stream);
        if let Some((ticket, since)) = o.waiting {
            let result = c.applied.get(&ticket.index);
            let mine = result.filter(|(term, _)| *term == ticket.term);
            if let Some((_, text)) = mine.filter(|_| !random.one_in(4)) {
                if text.starts_with("Refused") {
                    o.held = None;
                    refusals += 1;
                } else if text.starts_with("Acquired") {
                    o.held = Some((number_after(text, "epoch: "), number_after(text, "head: ")));
                } else {
                    replays += text.contains("Replayed") as u32;
                    let head = number_after(text, "head: ");
                    let old = answered.insert((o.stream, o.operation()), head);
                    assert!(old.is_none());
                    // After a replay the stream may have moved on. Ask again.
                    o.held = match text.contains("Committed") {
                        true => o.held.map(|(epoch, _)| (epoch, head)),
                        false => None,
                    };
                    o.number += 1;
                }
                o.waiting = None;
            } else if result.is_some() || step > since + 400 {
                // Lost, replaced or simply unheard. Retry the same operation.
                o.waiting = None;
                if random.one_in(2) {
                    o.held = None;
                }
            }
            continue;
        }
        let command = match o.held {
            None => command::acquire(&s, c.node(leader).replica().epoch(&s).unwrap()),
            Some((epoch, head)) => add(&s, epoch, head, &o.operation()),
        };
        if let Ok(ticket) = c.node(leader).propose(command) {
            o.waiting = Some((ticket, step));
            c.work(leader);
        }
    }
    // Repair everything. The group must agree and still accept work.
    c.cut.clear();
    for id in c.ids() {
        if !c.up(id) {
            c.start(id);
        }
    }
    let wanted = finish(&mut c);
    // A node may only be behind for a while. Equal positions with different
    // digests would be a real disagreement, so check that at every step.
    let mut waited = 0;
    let image = loop {
        let images: Vec<_> = wanted
            .iter()
            .map(|id| c.node(*id).replica().image())
            .collect();
        for a in &images {
            for b in &images {
                assert!(a[..9] != b[..9] || a == b, "seed {seed}: digests differ");
            }
        }
        if images.iter().all(|i| *i == images[0]) {
            break images[0].clone();
        }
        waited += 1;
        assert!(waited < 100, "seed {seed}: a node stays behind: {images:?}");
        c.tick_all();
    };
    for id in wanted {
        assert_eq!(c.node(id).replica().image(), image, "seed {seed} node {id}");
        for key in 0..2 {
            let events = c.payloads(id, &stream(key));
            assert!(events.windows(2).all(|w| w[0].0 <= w[1].0), "epochs");
            // An answered operation is stored once, where the answer said.
            for ((_, operation), head) in answered.iter().filter(|((k, _), _)| *k == key) {
                assert_eq!(events[*head as usize - 1].1, *operation, "seed {seed}");
            }
            let mut unique: Vec<_> = events.iter().map(|(_, p)| p).collect();
            unique.sort();
            unique.dedup();
            assert_eq!(unique.len(), events.len(), "seed {seed}: repeated event");
        }
    }
    println!(
        "seed {seed}: {} answers, {} entries, {changes} changes, {crashes} crashes, {cuts} cuts, {} installs, {refusals} refusals, {replays} replays, {waited} ticks behind",
        answered.len(), c.applied.len(), c.installs
    );
    assert!(answered.len() > 3 && crashes > 0 && cuts > 0);
}

/// Commit one last event and return who belongs to the group after it.
fn finish(c: &mut Cluster) -> BTreeSet<u64> {
    c.complete();
    let s = stream(9);
    let epoch = c.acquire(&s);
    let last = c.commit(add(&s, epoch, 0, "last"));
    assert!(last.contains("Committed"), "{last}");
    // `complete` sees only what is applied. A change that the leader had in its
    // log without a majority is applied now, so ask again who belongs to the group.
    c.complete();
    let leader = c.leader();
    c.node(leader).replica().members().unwrap().wanted
}

/// The leader has a change of members in its log that nobody else has heard of.
#[test]
fn a_change_on_its_way_counts_at_the_end() {
    for lost in 1..=3 {
        let mut c = Cluster::new(8);
        c.complete();
        let leader = c.leader();
        let (new, old) = (c.create(), leader % 5 + 1);
        for n in 0..lost {
            let command = match n {
                0 => Cluster::change(Some(new), Some(old)),
                _ => command::acquire(&stream(n), 0),
            };
            c.node(leader).propose(command).unwrap();
            c.work(leader);
            for m in std::mem::take(&mut c.queue) {
                c.lose(&m);
            }
        }
        let wanted = finish(&mut c);
        assert!(
            wanted.contains(&new) && !wanted.contains(&old),
            "{wanted:?}"
        );
        for _ in 0..3 {
            c.tick_all();
        }
        let image = c.node(new).replica().image();
        for id in wanted {
            assert_eq!(
                c.node(id).replica().image(),
                image,
                "node {id}, {lost} lost"
            );
        }
    }
}

macro_rules! seeds {
    ($($name:ident $seed:literal)*) => { $(#[test] fn $name() { run($seed) })* };
}
// Separate tests, so they run in parallel.
seeds!(seed_1 1 seed_2 2 seed_3 3 seed_4 4 seed_5 5 seed_6 6);
