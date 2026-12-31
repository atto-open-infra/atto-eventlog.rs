//! Owner processes that run the compiled `guests/account.atto`.
#![allow(dead_code)]
#[path = "../../../../net/tests/support/mod.rs"]
pub mod nodes;

use atto_eventlog_net::Stream;
use nodes::{payloads, Cluster};
use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{channel, Receiver};
use std::thread;
use std::time::Duration;

pub const TENANT: &str = "acme";
pub const ALICE: i64 = 1;
pub const BOB: i64 = 2;

/// The compiled actor program. README.md says how to build it.
fn account() -> String {
    std::env::var("ATTO_ACCOUNT").expect("set ATTO_ACCOUNT to the compiled program")
}

pub struct Owner {
    child: Child,
    said: Receiver<String>,
}

impl Drop for Owner {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn directory(cluster: &Cluster) -> PathBuf {
    let dir = cluster.root.path().join("owner");
    if !dir.exists() {
        std::fs::create_dir(&dir).unwrap();
        let mut conf: String = cluster
            .members
            .iter()
            .map(|m| format!("member {} {}\n", m.id, m.address))
            .collect();
        conf += &format!("stream alice {TENANT} bank account {ALICE}\n");
        conf += &format!("stream bob {TENANT} bank account {BOB}\n");
        let me = cluster.identity(TENANT);
        let files: [(&str, &[u8]); 4] = [
            ("owner.conf", conf.as_bytes()),
            ("ca.der", &me.ca),
            ("cert.der", &me.cert),
            ("key.der", &me.key),
        ];
        for (name, bytes) in files {
            std::fs::write(dir.join(name), bytes).unwrap();
        }
    }
    dir
}

impl Owner {
    pub fn start(cluster: &Cluster) -> Self {
        Self::run(cluster, &[&account(), "--carriers", "2", "--"])
    }

    /// An owner that is killed the moment it would tell its actor that a
    /// command is saved, so nobody gets an answer.
    pub fn killed_at_first_save(cluster: &Cluster) -> Self {
        let script = r#"while read -r line; do
            case "$line" in saved*) kill -9 $PPID; exit;; esac; echo "$line"
        done | "$0" --carriers 2 --"#;
        Self::run(cluster, &["sh", "-c", script, &account()])
    }

    fn run(cluster: &Cluster, program: &[&str]) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_atto-eventlog-owner"))
            .arg(directory(cluster))
            .args(program)
            .stdin(Stdio::piped())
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

    /// Send a line. A dead owner is not an error here, as for a real customer.
    pub fn say(&mut self, line: &str) {
        let _ = writeln!(self.child.stdin.as_mut().unwrap(), "{line}");
    }

    /// The next line, or `None` if the owner ended. Skips those that only say
    /// how a stream is being opened.
    pub fn next(&self) -> Option<String> {
        let quiet = |line: &String| line.starts_with("waiting ") || line.starts_with("restored ");
        std::iter::from_fn(|| self.line()).find(|line| !quiet(line))
    }

    pub fn line(&self) -> Option<String> {
        match self.said.recv_timeout(Duration::from_secs(60)) {
            Ok(line) => Some(line),
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => None,
            Err(_) => panic!("the owner says nothing"),
        }
    }

    /// The next `count` lines in alphabetical order.
    pub fn sorted(&self, count: usize) -> Vec<String> {
        let mut lines: Vec<_> = (0..count).map(|_| self.next().unwrap()).collect();
        lines.sort();
        lines
    }

    /// Ask and wait for the answer.
    pub fn ask(&mut self, line: &str) -> String {
        self.say(line);
        self.next().unwrap()
    }

    /// `STOP` freezes the process where it is, `CONT` lets it go on.
    pub fn signal(&self, name: &str) {
        let pid = self.child.id().to_string();
        let status = Command::new("kill")
            .args([format!("-{name}"), pid])
            .status();
        assert!(status.unwrap().success());
    }

    pub fn kill(&mut self) {
        self.child.kill().unwrap();
    }

    /// Close stdin and wait for the end.
    pub fn finish(mut self) -> (Vec<String>, bool) {
        drop(self.child.stdin.take());
        let rest = std::iter::from_fn(|| self.next()).collect();
        (rest, self.child.wait().unwrap().success())
    }
}

pub fn journal(cluster: &Cluster, key: i64) -> Stream {
    Stream::new(cluster.client(TENANT), nodes::stream(TENANT, key))
}

/// The balance changes that the journal has, oldest first. A reader that has
/// not seen anything yet may be behind, so it takes the stream first.
pub fn changes(cluster: &Cluster, key: i64) -> Vec<i64> {
    let mut stream = journal(cluster, key);
    stream.take().unwrap();
    let all = payloads(&mut stream);
    all.iter().map(|text| text.parse().unwrap()).collect()
}
