//! Atto programs, compiled by atto-source.llvm, whose actors live on five nodes. Needs
//! the programs from programs.sh in the directory ATTO_PROGRAMS.
//! ATTO_CHAOS_SECONDS and ATTO_CHAOS_SEED are optional.
mod support;

use std::io::{BufRead, BufReader};
use std::path::PathBuf;
use std::thread;
use std::time::{Duration, Instant};
use support::nodes::Cluster;
use support::owners::{number, stored, Random};
use support::transfers::{end, program, start, Transfers};
use support::{directory, TENANT};

/// Not a test by itself: the others run this binary again as a node.
#[test]
fn node_process() {
    support::nodes::node_process();
}

/// The balance, added up from the events alone. The account lives in one of the groups.
fn balance(groups: &[Cluster], name: &str) -> i64 {
    let all = groups
        .iter()
        .map(|group| stored(group.client(TENANT), name).0);
    let mut all = all.filter(|events| !events.is_empty());
    let events = all.next().unwrap_or_default();
    assert!(all.next().is_none(), "{name} is in two groups");
    events.iter().fold(0, |balance, (kind, amount)| {
        let now = match kind {
            2 => balance + amount,
            3 => balance - amount,
            _ => balance,
        };
        assert!(now >= 0, "{name} was below zero");
        now
    })
}

fn check_balances(groups: &[Cluster], expected: [i64; 4]) {
    let found = [0, 1, 2, 3].map(|i| balance(groups, &format!("account-{i}")));
    assert_eq!(found, expected);
}

/// Each group has five nodes.
fn groups(count: usize, keep: u64, lease: u64) -> (Vec<Cluster>, Vec<PathBuf>) {
    let all: Vec<_> = (0..count)
        .map(|_| Cluster::with_lease(&[TENANT], keep, lease))
        .collect();
    let dirs = all.iter().map(|one| directory(one, TENANT, "program"));
    let dirs = dirs.collect();
    (all, dirs)
}

#[test]
fn several_programs_share_the_actors() {
    share(1);
}

#[test]
fn several_programs_share_the_actors_of_two_groups() {
    share(2);
}

fn share(count: usize) {
    let (transfers_program, many) = (program("transfers"), program("many"));
    let (cluster, dir) = groups(count, 1000, 1000);
    let Transfers {
        lines, balances, ..
    } = Transfers::new();
    assert!(lines.iter().any(|line| line.contains("refused")));
    // Two at once take the actors from each other, and the third one only repeats.
    let both = [0; 2].map(|_| start(&transfers_program, &dir));
    let other = start(&many, &dir);
    for one in both {
        assert_eq!(end(one), (lines.clone(), Some(0)));
    }
    assert_eq!(end(other), (vec!["ended".into()], Some(0)));
    assert_eq!(end(start(&transfers_program, &dir)), (lines, Some(0)));
    check_balances(&cluster, balances);
    for i in 0..32 {
        assert_eq!(balance(&cluster, &format!("from-{i}")), 30);
        assert_eq!(balance(&cluster, &format!("to-{i}")), 70);
    }
}

#[test]
fn killed_programs_and_nodes_lose_and_repeat_nothing() {
    kill(1);
}

#[test]
fn the_same_with_transfers_between_two_groups() {
    kill(2);
}

/// Whether an account in one of the groups waits for a decision.
fn open(groups: &[Cluster]) -> bool {
    let mut all = groups
        .iter()
        .map(|group| group.client(TENANT).waiting(TENANT, None, 9));
    all.any(|found| !found.unwrap().is_empty())
}

#[test]
fn a_transfer_between_groups_that_a_killed_program_left_open_ends() {
    let (transfers_program, idle) = (program("transfers"), program("waits"));
    let Transfers {
        lines, balances, ..
    } = Transfers::new();
    let mut random = Random(number("ATTO_CHAOS_SEED", 1) | 1);
    let (mut cluster, mut dir) = groups(2, 1000, 1000);
    let (mut done, mut tries) = (0, 0);
    // The last message of a killed program can still be on its way, or the node that answers
    // is behind. So it only counts if it stays open while nobody is there.
    while !open(&cluster) || {
        thread::sleep(Duration::from_secs(2));
        !open(&cluster)
    } {
        assert!(tries < 200, "no transfer was open after {tries} kills");
        tries += 1;
        if done == lines.len() {
            // Every transfer is done, so there is nothing left to stop.
            (cluster, dir) = groups(2, 1000, 1000);
            done = 0;
        }
        let mut child = start(&transfers_program, &dir);
        let mut output = BufReader::new(child.stdout.take().unwrap()).lines();
        // Up to here it repeats what an earlier one has done.
        let known = output.by_ref().take(done + 1).count();
        assert_eq!(known, done + 1);
        thread::sleep(Duration::from_millis(random.below(60)));
        let _ = child.kill();
        child.wait().unwrap();
        done = known + output.count();
    }
    println!("open after {tries} kills");
    let mut child = start(&idle, &dir);
    let since = Instant::now();
    while open(&cluster) {
        assert!(
            since.elapsed() < Duration::from_secs(25),
            "it is still open"
        );
        thread::sleep(Duration::from_millis(100));
    }
    assert!(child.try_wait().unwrap().is_none());
    let _ = child.kill();
    assert_eq!(end(child), (vec!["ready".into()], None));
    assert_eq!(end(start(&transfers_program, &dir)), (lines, Some(0)));
    check_balances(&cluster, balances);
}

fn kill(count: usize) {
    let program = program("transfers");
    let seed = number("ATTO_CHAOS_SEED", 1);
    let stop = Instant::now() + Duration::from_secs(number("ATTO_CHAOS_SECONDS", 20));
    println!("seed {seed}");
    let mut random = Random(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let Transfers {
        lines, balances, ..
    } = Transfers::new();
    let (mut kills, mut nodes, mut finished) = (0, 0, 0);
    while finished == 0 || Instant::now() < stop {
        let (mut cluster, dir) = groups(count, 40, 300);
        let mut down: Option<(usize, u64)> = None;
        // The first transaction of a group needs all nodes. A program does one before it
        // starts, so it is done when the first line comes.
        let mut first = start(&program, &dir);
        let output = BufReader::new(first.stdout.take().unwrap());
        assert_eq!(output.lines().next().unwrap().unwrap(), lines[0]);
        let _ = first.kill();
        first.wait().unwrap();
        let round = Instant::now();
        for tries in 0.. {
            let mut child = start(&program, &dir);
            // All steps take half a second here. Every start repeats the steps before, so on
            // a slow machine each one gets a little more time.
            let time = 1 + random.below(800) + 200 * tries;
            let end_at = Instant::now() + Duration::from_millis(time);
            let mut change = Instant::now() + Duration::from_millis(random.below(time));
            while Instant::now() < end_at && child.try_wait().unwrap().is_none() {
                thread::sleep(Duration::from_millis(5));
                if Instant::now() < change {
                    continue;
                }
                change = end_at;
                match down.take() {
                    Some((group, id)) => cluster[group].start(id),
                    None => {
                        let group = random.below(count as u64) as usize;
                        let id = random.below(5) + 1;
                        cluster[group].kill(id);
                        nodes += 1;
                        down = Some((group, id));
                    }
                }
            }
            let _ = child.kill();
            let (said, code) = end(child);
            assert_eq!(said, lines[..said.len()]);
            if code == Some(0) {
                assert_eq!(said.len(), lines.len());
                break;
            }
            assert_eq!(code, None);
            kills += 1;
            let (now, all) = (said.len(), lines.len());
            let late = round.elapsed() > Duration::from_secs(300);
            assert!(
                !late,
                "{now} of {all} lines in {time} ms, stopped: {down:?}"
            );
        }
        if let Some((group, id)) = down {
            cluster[group].start(id);
        }
        check_balances(&cluster, balances);
        finished += 1;
        println!("to the end in {:?}", round.elapsed());
    }
    println!("{finished} times to the end, {kills} programs and {nodes} nodes killed");
    assert!(kills > 0 && nodes > 0, "nothing was tested");
}
