//! Atto programs, compiled by atto-source.llvm, whose actors live on five nodes. Needs
//! the programs from programs.sh in the directory ATTO_PROGRAMS.
//! ATTO_CHAOS_SECONDS and ATTO_CHAOS_SEED are optional.
mod support;

use std::io::{BufRead, BufReader, Read};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};
use support::nodes::Cluster;
use support::owners::{number, stored, Random};
use support::{directory, TENANT};

/// Not a test by itself: the others run this binary again as a node.
#[test]
fn node_process() {
    support::nodes::node_process();
}

fn program(name: &str) -> PathBuf {
    let dir = std::env::var("ATTO_PROGRAMS");
    let dir = dir.expect("set ATTO_PROGRAMS to the directory from programs.sh");
    let program = Path::new(&dir).join(name);
    // macOS checks a new program for up to a minute when it runs for the first time.
    // Without its journal, the program does not start.
    let status = Command::new(&program).stderr(Stdio::null()).status();
    assert_eq!(status.unwrap().code(), Some(1));
    program
}

fn start(program: &Path, journal: &Path) -> Child {
    let mut command = Command::new(program);
    let command = command.arg("--journal").arg(journal).stdout(Stdio::piped());
    command.spawn().unwrap()
}

/// What it printed, in complete lines, and its exit code. `None` if it was killed.
fn end(mut child: Child) -> (Vec<String>, Option<i32>) {
    let mut text = String::new();
    let mut output = child.stdout.take().unwrap();
    output.read_to_string(&mut text).unwrap();
    let code = child.wait().unwrap().code();
    let complete = text.rfind('\n').map_or(0, |end| end + 1);
    (text[..complete].lines().map(String::from).collect(), code)
}

/// What transfers.atto prints, computed without it, and the balances after that.
fn transfers() -> (Vec<String>, [i64; 4]) {
    let (mut lines, mut balance) = (vec![], [100i64; 4]);
    for i in 0..4 {
        lines.push(format!("open {i} committed"));
        lines.push(format!("first {i} committed"));
    }
    for i in 0..40usize {
        let from = i % 4;
        let to = (from + 1 + i % 3) % 4;
        let amount = i as i64 * 37 % 90 + 1;
        if amount > balance[from] {
            lines.push(format!("transfer {i} refused 0 insufficient funds"));
            continue;
        }
        balance[from] -= amount;
        balance[to] += amount;
        lines.push(format!("transfer {i} committed"));
    }
    (lines, balance)
}

/// The balance, added up from the events alone.
fn balance(cluster: &Cluster, name: &str) -> i64 {
    let (events, _) = stored(cluster.client(TENANT), name);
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

fn check_balances(cluster: &Cluster, expected: [i64; 4]) {
    let found = [0, 1, 2, 3].map(|i| balance(cluster, &format!("account-{i}")));
    assert_eq!(found, expected);
}

#[test]
fn several_programs_share_the_actors() {
    let (transfers_program, many) = (program("transfers"), program("many"));
    let cluster = Cluster::with_lease(&[TENANT], 1000, 1000);
    let dir = directory(&cluster, TENANT, "program");
    let (lines, balances) = transfers();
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
    let program = program("transfers");
    let seed = number("ATTO_CHAOS_SEED", 1);
    let stop = Instant::now() + Duration::from_secs(number("ATTO_CHAOS_SECONDS", 20));
    println!("seed {seed}");
    let mut random = Random(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let (lines, balances) = transfers();
    let (mut kills, mut nodes, mut finished) = (0, 0, 0);
    while finished == 0 || Instant::now() < stop {
        let mut cluster = Cluster::new(&[TENANT], 40);
        let dir = directory(&cluster, TENANT, "program");
        let mut down = None;
        // The first transaction of a group needs all nodes. It is in line 9.
        let mut first = start(&program, &dir);
        let output = BufReader::new(first.stdout.take().unwrap());
        assert_eq!(output.lines().nth(8).unwrap().unwrap(), lines[8]);
        let _ = first.kill();
        first.wait().unwrap();
        let round = Instant::now();
        for tries in 0.. {
            let mut child = start(&program, &dir);
            // Every start repeats the steps before. On a slow machine that takes longer than
            // the first ones get, so each one gets a second more.
            let time = 500 + random.below(4000) + 1000 * tries;
            let end_at = Instant::now() + Duration::from_millis(time);
            let mut change = Instant::now() + Duration::from_millis(random.below(1500));
            while Instant::now() < end_at && child.try_wait().unwrap().is_none() {
                thread::sleep(Duration::from_millis(5));
                if Instant::now() < change {
                    continue;
                }
                change = end_at;
                match down.take() {
                    Some(id) => cluster.start(id),
                    None => {
                        let id = random.below(5) + 1;
                        cluster.kill(id);
                        nodes += 1;
                        down = Some(id);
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
        if let Some(id) = down {
            cluster.start(id);
        }
        check_balances(&cluster, balances);
        finished += 1;
        println!("to the end in {:?}", round.elapsed());
    }
    println!("{finished} times to the end, {kills} programs and {nodes} nodes killed");
    assert!(kills > 0 && nodes > 0, "nothing was tested");
}
