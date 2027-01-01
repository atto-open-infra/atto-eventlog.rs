//! Owners and nodes are killed and frozen at random while customers repeat
//! what got no answer. `ATTO_CHAOS_SECONDS` and `ATTO_CHAOS_SEED` are optional.
mod support;

use std::time::{Duration, Instant};
use support::nodes::Cluster;
use support::*;

/// Not a test by itself: the others run this binary again as a node.
#[test]
fn node_process() {
    nodes::node_process();
}

fn number(name: &str, default: u64) -> u64 {
    std::env::var(name).map_or(default, |text| text.parse().unwrap())
}

struct Random(u64);

impl Random {
    fn below(&mut self, limit: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % limit
    }
}

/// A command whose amount no other command has, and its first answer.
struct Asked {
    line: String,
    change: i64,
    answer: Option<String>,
}

#[test]
fn every_answer_is_in_the_journal_once() {
    let seed = number("ATTO_CHAOS_SEED", 1);
    let end = Instant::now() + Duration::from_secs(number("ATTO_CHAOS_SECONDS", 20));
    println!("seed {seed}");
    let mut random = Random(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let mut cluster = Cluster::new(&[TENANT], 40);
    let mut asked: Vec<Asked> = vec![];
    let (mut kills, mut unanswered, mut restored, mut down) = (0, 0, 0, None);
    while Instant::now() < end {
        let mut owner = match random.below(3) {
            0 => Owner::killed_at_first_save(&cluster),
            _ => Owner::start(&cluster),
        };
        // The filter can kill it as soon as one of the two is open.
        let mut open = 0;
        while open < 2 {
            match owner.line() {
                Some(line) if line.starts_with("open ") => open += 1,
                Some(line) if line.starts_with("restored ") => restored += 1,
                Some(line) => assert!(line.starts_with("waiting "), "{line}"),
                None => break,
            }
        }
        for _ in 0..random.below(25) {
            // Repeat an open question first, or now and then an answered one.
            let again = asked.iter().position(|a| a.answer.is_none());
            let old = !asked.is_empty() && random.below(5) == 0;
            let at = again.unwrap_or_else(|| match old {
                true => random.below(asked.len() as u64) as usize,
                false => {
                    let amount = asked.len() as i64 + 1;
                    let deposit = random.below(2) == 0;
                    let kind = if deposit { "deposit" } else { "withdraw" };
                    asked.push(Asked {
                        line: format!("alice {amount} {kind} {amount}"),
                        change: if deposit { amount } else { -amount },
                        answer: None,
                    });
                    asked.len() - 1
                }
            });
            owner.say(&asked[at].line);
            // Sometimes it dies while the command is on its way.
            if random.below(20) == 0 {
                std::thread::sleep(Duration::from_millis(random.below(60)));
                owner.kill();
            }
            let Some(answer) = owner.next() else {
                unanswered += 1;
                break;
            };
            let Asked {
                line,
                answer: first,
                ..
            } = &mut asked[at];
            let first = first.get_or_insert_with(|| answer.clone());
            assert_eq!(*first, answer, "another answer to {line}");
        }
        owner.kill();
        kills += 1;
        // At most one node is down, and it comes back later.
        match down.take() {
            Some(id) => cluster.start(id),
            None => {
                let id = random.below(5) + 1;
                cluster.kill(id);
                down = Some(id);
            }
        }
    }
    if let Some(id) = down {
        cluster.start(id);
    }

    // One last owner answers what is open, and repeats all other answers.
    let mut owner = Owner::start(&cluster);
    owner.sorted(2);
    for a in &mut asked {
        let answer = owner.ask(&a.line);
        assert_eq!(*a.answer.get_or_insert_with(|| answer.clone()), answer);
    }
    drop(owner);

    let (mut balance, mut left) = (0, changes(&cluster, ALICE));
    let total = left.len();
    let mut accepted: Vec<(i64, i64)> = asked
        .iter()
        .filter_map(|a| {
            let answer = a.answer.as_ref().unwrap();
            let (_, balance) = answer.split_once(" accepted:")?;
            Some((a.change, balance.parse().unwrap()))
        })
        .collect();
    for change in left.drain(..) {
        balance += change;
        assert!(balance >= 0, "overdrawn by {change}");
        let at = accepted.iter().position(|a| *a == (change, balance));
        accepted.remove(at.unwrap_or_else(|| panic!("nobody was told about {change}")));
    }
    assert!(accepted.is_empty(), "answered, but not saved: {accepted:?}");
    println!(
        "{} commands, {total} events, {kills} owners killed, {unanswered} commands without an answer at first, {restored} snapshots used",
        asked.len()
    );
    assert!(total > 0 && unanswered > 0, "nothing was tested");
}
