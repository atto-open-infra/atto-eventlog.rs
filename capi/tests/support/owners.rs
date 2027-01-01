//! Processes that own bank accounts, and what they must never get wrong.
use super::TENANT;
use atto_eventlog::{Key, StreamId};
use atto_eventlog_net::{Client, Stream};
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{channel, Receiver, RecvTimeoutError};
use std::sync::Once;
use std::thread;
use std::time::{Duration, Instant};

pub fn host() -> String {
    static READY: Once = Once::new();
    let host = std::env::var("ATTO_ACTOR_HOST");
    let host = host.expect("set ATTO_ACTOR_HOST to the program from build.sh");
    // macOS checks a new program for up to a minute when it runs for the first time.
    READY.call_once(|| assert_eq!(Command::new(&host).status().unwrap().code(), Some(64)));
    host
}

pub fn number(name: &str, default: u64) -> u64 {
    std::env::var(name).map_or(default, |text| text.parse().unwrap())
}

pub struct Random(pub u64);

impl Random {
    pub fn below(&mut self, limit: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % limit
    }
}

/// The balance after this many commands. The first one opens the account. Command n
/// deposits n, or every third one withdraws 1.
pub fn balance(commands: i64) -> i64 {
    let change = |n| if n % 3 == 0 { -1 } else { n };
    (2..=commands).map(change).sum()
}

/// One process with all accounts. They send commands as fast as they can.
pub struct Owner {
    pub child: Child,
    said: Receiver<String>,
}

impl Drop for Owner {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[derive(Debug)]
pub struct Line {
    pub kind: String,
    pub name: String,
    pub commands: i64,
    pub balance: i64,
}

impl Owner {
    pub fn start(dir: &Path, accounts: usize) -> Self {
        Self::start_in(&[], dir, accounts)
    }

    /// `inside` is a command that runs another one, or empty.
    pub fn start_in(inside: &[&str], dir: &Path, accounts: usize) -> Self {
        let host = host();
        let words: Vec<&str> = inside.iter().copied().chain([host.as_str()]).collect();
        let mut child = Command::new(words[0])
            .args(&words[1..])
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
    pub fn line(&self, wait: Duration) -> Option<Line> {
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

    pub fn signal(&self, name: &str) {
        let pid = self.child.id().to_string();
        let status = Command::new("kill")
            .args([format!("-{name}"), pid])
            .status();
        assert!(status.unwrap().success());
    }
}

/// What was acknowledged, over all owners.
#[derive(Default)]
pub struct Accounts {
    pub known: BTreeMap<String, i64>,
    pub acknowledged: u64,
    pub stored_only: u64,
}

impl Accounts {
    /// Every line must fit what was said before.
    pub fn hear(&mut self, line: &Line) {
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

    pub fn listen(&mut self, owner: &Owner, time: Duration) {
        let end = Instant::now() + time;
        while let Some(wait) = end.checked_duration_since(Instant::now()) {
            if let Some(line) = owner.line(wait) {
                self.hear(&line);
            }
        }
    }

    /// Kill an owner, and hear what it had said before.
    pub fn kill(&mut self, mut owner: Owner) {
        owner.child.kill().unwrap();
        while let Some(line) = owner.line(Duration::from_secs(10)) {
            self.hear(&line);
        }
    }

    /// Send the effects that are left. Then every command and every effect must be in
    /// the journal once. Returns how many effects there were.
    pub fn check(&self, client: impl Fn() -> Client, dir: &Path) -> usize {
        let mut settle = Command::new(host());
        let settle = settle.arg("settle").arg(dir);
        let status = settle
            .arg(self.known.len().to_string())
            .stdout(Stdio::null());
        assert!(status.status().unwrap().success());
        let (mut sent, mut amount) = (0, 0);
        for (name, known) in &self.known {
            let (events, pending) = stored(client(), name);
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
        let (events, _) = stored(client(), "collector");
        let received: Vec<_> = events.iter().filter(|(kind, _)| *kind == 2).collect();
        assert_eq!(received.len(), sent);
        assert_eq!(received.iter().map(|(_, cents)| cents).sum::<i64>(), amount);
        sent
    }
}

/// The events of an account with their kind and amount, without those that declare a
/// type, and the number of effects that are not confirmed.
pub fn stored(client: Client, name: &str) -> (Vec<(u32, i64)>, usize) {
    let id = Key::Text(name.into());
    let id = StreamId::new(TENANT, "demo.bank", "BankAccount.account", id).unwrap();
    let mut stream = Stream::new(client, id);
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
