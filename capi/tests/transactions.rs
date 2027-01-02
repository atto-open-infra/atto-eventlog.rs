//! One command that changes several event-sourced actors, compiled by atto-source.llvm,
//! on five nodes. Needs the programs from build.sh, next to ATTO_ACTOR_HOST.
//! ATTO_CHAOS_SECONDS and ATTO_CHAOS_SEED are optional.
mod support;

use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::mpsc::channel;
use std::thread;
use std::time::{Duration, Instant};
use support::nodes::Cluster;
use support::owners::{number, Random};
use support::{directory, TENANT};

/// Not a test by itself: the others run this binary again as a node.
#[test]
fn node_process() {
    support::nodes::node_process();
}

fn program() -> PathBuf {
    let host = std::env::var("ATTO_ACTOR_HOST");
    let host = host.expect("set ATTO_ACTOR_HOST to the program from build.sh");
    let program = Path::new(&host).with_file_name("transactions");
    // macOS checks a new program for up to a minute when it runs for the first time.
    assert_eq!(Command::new(&program).status().unwrap().code(), Some(64));
    program
}

#[test]
fn several_actors_change_together_or_not_at_all() {
    let program = program();
    let cluster = Cluster::with_lease(&[TENANT], 1000, 1000);
    let both = ["one", "two"].map(|name| directory(&cluster, TENANT, name));
    let output = Command::new(program)
        .arg("check")
        .args(both)
        .stderr(Stdio::inherit())
        .output()
        .unwrap();
    let text = String::from_utf8(output.stdout).unwrap();
    println!("{text}");
    assert!(output.status.success());
    assert_eq!(text.matches("ok ").count(), 6);
}

#[test]
fn no_transfer_is_lost_split_or_done_twice() {
    const ACCOUNTS: &str = "5";
    let program = program();
    let seed = number("ATTO_CHAOS_SEED", 1);
    let end = Instant::now() + Duration::from_secs(number("ATTO_CHAOS_SECONDS", 20));
    println!("seed {seed}");
    let mut random = Random(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let mut cluster = Cluster::new(&[TENANT], 40);
    let dir = directory(&cluster, TENANT, "owner");
    let (mut last, mut owners, mut nodes, mut down) = (0u64, 0, 0, None);
    while Instant::now() < end {
        let mut owner = Command::new(&program)
            .arg("run")
            .arg(&dir)
            .args([ACCOUNTS, &(last + 1).to_string()])
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let output = BufReader::new(owner.stdout.take().unwrap());
        let (tx, said) = channel();
        let reader = thread::spawn(move || {
            output.lines().map_while(Result::ok).for_each(|line| {
                let _ = tx.send(line);
            });
        });
        let hear = |line: &str, last: &mut u64| {
            assert_eq!(line, format!("done {}", *last + 1));
            *last += 1;
        };
        if let Ok(line) = said.recv_timeout(Duration::from_secs(60)) {
            hear(&line, &mut last);
        }
        // Kill a node while the owner works, and now and then the leader.
        let stop = Instant::now() + Duration::from_millis(random.below(3000));
        let mut change = Instant::now() + Duration::from_millis(random.below(1500));
        while let Some(wait) = stop.checked_duration_since(Instant::now()) {
            if let Ok(line) = said.recv_timeout(wait.min(Duration::from_millis(20))) {
                hear(&line, &mut last);
            }
            if Instant::now() < change {
                continue;
            }
            change = stop;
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
        // It may have ended by itself, when it could not know what was stored.
        let _ = owner.kill();
        let code = owner.wait().unwrap().code();
        assert!(matches!(code, None | Some(3)), "{code:?}");
        reader.join().unwrap();
        said.try_iter().for_each(|line| hear(&line, &mut last));
        owners += 1;
    }
    if let Some(id) = down {
        cluster.start(id);
    }
    let settle = Command::new(&program)
        .arg("settle")
        .arg(&dir)
        .args([ACCOUNTS, &last.to_string()])
        .status();
    assert!(settle.unwrap().success());
    println!("{last} transfers, {owners} owners and {nodes} nodes killed");
    assert!(last > 50 && nodes > 0, "nothing was tested");
}
