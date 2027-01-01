//! Event-sourced actors, compiled by atto-source.llvm, that keep their state on five
//! nodes. Needs the host from build.sh in ATTO_ACTOR_HOST. ATTO_CHAOS_SECONDS and
//! ATTO_CHAOS_SEED are optional.
mod support;

use atto_eventlog::{Key, StreamId};
use atto_eventlog_net::Stream;
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{channel, Receiver, RecvTimeoutError};
use std::sync::Once;
use std::thread;
use std::time::{Duration, Instant};
use support::nodes::Cluster;
use support::{directory, TENANT};

/// Not a test by itself: the others run this binary again as a node.
#[test]
fn node_process() {
    support::nodes::node_process();
}

fn host() -> String {
    static READY: Once = Once::new();
    let host = std::env::var("ATTO_ACTOR_HOST");
    let host = host.expect("set ATTO_ACTOR_HOST to the program from build.sh");
    // macOS checks a new program for up to a minute when it runs for the first time.
    READY.call_once(|| assert_eq!(Command::new(&host).status().unwrap().code(), Some(64)));
    host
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

/// The balance after this many commands. The first one opens the account. Command n
/// deposits n, or every third one withdraws 1.
fn balance(commands: i64) -> i64 {
    let change = |n| if n % 3 == 0 { -1 } else { n };
    (2..=commands).map(change).sum()
}

/// One process with all accounts. They send commands as fast as they can.
struct Owner {
    child: Child,
    said: Receiver<String>,
}

impl Drop for Owner {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[derive(Debug)]
struct Line {
    kind: String,
    name: String,
    commands: i64,
    balance: i64,
}

impl Owner {
    fn start(dir: &Path, accounts: usize) -> Self {
        let mut child = Command::new(host())
            .arg("run")
            .arg(dir)
            .arg(accounts.to_string())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let output = BufReader::new(child.stdout.take().unwrap());
        let (tx, said) = channel();
        thread::spawn(move || {
            for line in output.lines().map_while(Result::ok) {
                if tx.send(line).is_err() {
                    break;
                }
            }
        });
        Self { child, said }
    }

    /// The next complete line, or `None` if there is none in this time or the process
    /// has ended.
    fn line(&self, wait: Duration) -> Option<Line> {
        let line = match self.said.recv_timeout(wait) {
            Ok(line) => line,
            Err(RecvTimeoutError::Timeout | RecvTimeoutError::Disconnected) => return None,
        };
        let [kind, name, commands, balance] = line.split(' ').collect::<Vec<_>>()[..] else {
            return None;
        };
        Some(Line {
            kind: kind.into(),
            name: name.into(),
            commands: commands.parse().ok()?,
            balance: balance.parse().ok()?,
        })
    }

    fn signal(&self, name: &str) {
        let pid = self.child.id().to_string();
        let status = Command::new("kill")
            .args([format!("-{name}"), pid])
            .status();
        assert!(status.unwrap().success());
    }
}

/// What was acknowledged, over all owners.
#[derive(Default)]
struct Accounts {
    known: BTreeMap<String, i64>,
    acknowledged: u64,
    stored_only: u64,
}

impl Accounts {
    /// Every line must fit what was said before.
    fn hear(&mut self, line: &Line) {
        let last = self.known.get(&line.name).copied().unwrap_or(0);
        match line.kind.as_str() {
            "open" => {
                // A command whose reply nobody saw is stored completely or not at all.
                let more = line.commands - last;
                assert!(more == 0 || more == 1, "{line:?} after {last}");
                self.stored_only += more as u64;
            }
            "ack" => {
                assert_eq!(line.commands, last + 1, "{line:?}");
                self.acknowledged += 1;
            }
            _ => panic!("{line:?}"),
        }
        assert_eq!(line.balance, balance(line.commands), "{line:?}");
        self.known.insert(line.name.clone(), line.commands);
    }

    /// Kill an owner, and hear what it had said before.
    fn kill(&mut self, mut owner: Owner) {
        owner.child.kill().unwrap();
        while let Some(line) = owner.line(Duration::from_secs(10)) {
            self.hear(&line);
        }
    }

    /// Send the effects that are left. Then every command and every effect must be in
    /// the journal once. Returns how many effects there were.
    fn check(&self, cluster: &Cluster, dir: &Path) -> usize {
        let mut settle = Command::new(host());
        let settle = settle.arg("settle").arg(dir);
        let status = settle
            .arg(self.known.len().to_string())
            .stdout(Stdio::null());
        assert!(status.status().unwrap().success());
        let (mut sent, mut amount) = (0, 0);
        for (name, known) in &self.known {
            let (events, pending) = stored(cluster, name);
            assert_eq!(pending, 0, "{name}");
            let commands = events.len() as i64;
            assert!(
                [*known, known + 1].contains(&commands),
                "{name}: {commands}"
            );
            for (at, (kind, _)) in events.iter().enumerate() {
                let n = at + 1;
                let expected = if n == 1 {
                    1
                } else if n % 3 == 0 {
                    3
                } else {
                    2
                };
                assert_eq!(*kind, expected, "{name} {n}");
            }
            let withdrawn = events.iter().filter(|(kind, _)| *kind == 3);
            let withdrawn: Vec<_> = withdrawn.map(|(_, cents)| *cents).collect();
            sent += withdrawn.len();
            amount += withdrawn.iter().sum::<i64>();
        }
        // The collector has one deposit for each withdrawal.
        let (events, _) = stored(cluster, "collector");
        let received: Vec<_> = events.iter().filter(|(kind, _)| *kind == 2).collect();
        assert_eq!(received.len(), sent);
        assert_eq!(received.iter().map(|(_, cents)| cents).sum::<i64>(), amount);
        sent
    }
}

/// The events of an account with their kind and amount, without those that declare a
/// type, and the number of effects that are not confirmed.
fn stored(cluster: &Cluster, name: &str) -> (Vec<(u32, i64)>, usize) {
    let id = Key::Text(name.into());
    let id = StreamId::new(TENANT, "demo.bank", "BankAccount.account", id).unwrap();
    let mut stream = Stream::new(cluster.client(TENANT), id);
    let (epoch, head) = stream.take().unwrap();
    let (mut all, mut after) = (vec![], 0);
    while after < head {
        let page = stream.read(after, 1000).unwrap();
        after = page.last().unwrap().sequence;
        all.extend(
            page.into_iter()
                .filter(|one| one.event.kind != 0)
                .map(|one| {
                    let amount = one.event.payload.try_into().map_or(0, i64::from_be_bytes);
                    (one.event.kind, amount)
                }),
        );
    }
    (all, stream.pending(epoch, 100).unwrap().len())
}

/// The same checks that the host runs on a local file, with one tenant for each.
#[test]
fn the_service_works_as_on_a_local_disk() {
    let tenants: Vec<String> = (1..=20).map(|n| format!("check-{n}.db")).collect();
    let tenants: Vec<&str> = tenants.iter().map(String::as_str).collect();
    let cluster = Cluster::with_lease(&tenants, 1000, 1000);
    let mut checks = PathBuf::new();
    for name in tenants {
        checks = directory(&cluster, name, &format!("checks/{name}"));
    }
    let output = Command::new(host())
        .arg("check")
        .arg(checks.parent().unwrap())
        .stderr(Stdio::inherit())
        .output()
        .unwrap();
    let text = String::from_utf8(output.stdout).unwrap();
    println!("{text}");
    assert!(output.status.success());
    assert_eq!(text.matches("ok ").count(), 9);
}

#[test]
fn an_owner_that_was_frozen_stops_when_it_wakes_up() {
    let cluster = Cluster::with_lease(&[TENANT], 1000, 1000);
    let dir = directory(&cluster, TENANT, "owner");
    let mut accounts = Accounts::default();
    let old = Owner::start(&dir, 3);
    let second = Duration::from_secs(1);
    while accounts.acknowledged < 30 {
        accounts.hear(&old.line(60 * second).expect("the owner says nothing"));
    }

    // It is there, so the next one waits.
    let new = Owner::start(&dir, 3);
    let end = Instant::now() + 3 * second;
    while Instant::now() < end {
        if let Some(line) = old.line(second) {
            accounts.hear(&line);
        }
    }
    assert!(new.line(second / 10).is_none());

    old.signal("STOP");
    while let Some(line) = old.line(second / 10) {
        accounts.hear(&line);
    }
    let (before, mut opened) = (accounts.acknowledged, BTreeMap::new());
    while accounts.acknowledged < before + 30 {
        let line = new.line(60 * second);
        let line = line.expect("the next owner says nothing");
        accounts.hear(&line);
        opened.entry(line.name).or_insert(line.commands);
    }
    old.signal("CONT");
    let mut lost = 0;
    while lost < 3 {
        let line = old.line(60 * second).expect("the old owner says nothing");
        if line.kind == "lost" {
            lost += 1;
            continue;
        }
        // The nodes stored this one before the next owner came.
        assert!(
            line.kind == "ack" && line.commands <= opened[&line.name],
            "{line:?}"
        );
        assert_eq!(line.balance, balance(line.commands));
    }
    assert!(old.line(second).is_none());
    drop(old);
    accounts.kill(new);
    accounts.check(&cluster, &dir);
}

#[test]
fn every_acknowledged_command_is_in_the_journal_once() {
    const ACCOUNTS: usize = 8;
    host();
    let seed = number("ATTO_CHAOS_SEED", 1);
    let end = Instant::now() + Duration::from_secs(number("ATTO_CHAOS_SECONDS", 20));
    println!("seed {seed}");
    let mut random = Random(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let mut cluster = Cluster::new(&[TENANT], 40);
    let dir = directory(&cluster, TENANT, "owner");
    let mut accounts = Accounts::default();
    let (mut owners, mut nodes, mut down) = (0, 0, None);
    while Instant::now() < end {
        let owner = Owner::start(&dir, ACCOUNTS);
        let first = owner.line(Duration::from_secs(60));
        accounts.hear(&first.expect("the owner says nothing"));
        // Kill a node while the owner works, and now and then the leader.
        let stop = Instant::now() + Duration::from_millis(random.below(3000));
        let mut change = Instant::now() + Duration::from_millis(random.below(1500));
        while let Some(wait) = stop.checked_duration_since(Instant::now()) {
            if let Some(line) = owner.line(wait.min(Duration::from_millis(20))) {
                accounts.hear(&line);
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
        accounts.kill(owner);
        owners += 1;
    }
    if let Some(id) = down {
        cluster.start(id);
    }
    let effects = accounts.check(&cluster, &dir);
    println!(
        "{} acknowledged commands, {} stored without a reply, {effects} effects, {owners} owners and {nodes} nodes killed",
        accounts.acknowledged, accounts.stored_only
    );
    assert!(
        accounts.acknowledged > 100 && effects > 30 && nodes > 0,
        "nothing was tested"
    );
}
