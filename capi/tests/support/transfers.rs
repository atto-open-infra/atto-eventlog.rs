//! The program transfers.atto, compiled by programs.sh, and what it has to do.
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};

pub fn program(name: &str) -> PathBuf {
    let dir = std::env::var("ATTO_PROGRAMS");
    let dir = dir.expect("set ATTO_PROGRAMS to the directory from programs.sh");
    let program = Path::new(&dir).join(name);
    // macOS checks a new program for up to a minute when it runs for the first time.
    // Without its journal, the program does not start.
    let status = Command::new(&program).stderr(Stdio::null()).status();
    assert_eq!(status.unwrap().code(), Some(1));
    program
}

pub fn start(program: &Path, journals: &[PathBuf]) -> Child {
    start_in(&[], program, journals)
}

/// `inside` is a command that runs another one, or empty.
pub fn start_in(inside: &[&str], program: &Path, journals: &[PathBuf]) -> Child {
    let mut words = inside.iter().map(PathBuf::from).chain([program.into()]);
    let mut command = Command::new(words.next().unwrap());
    command.args(words);
    for journal in journals {
        command.arg("--journal").arg(journal);
    }
    command.stdout(Stdio::piped()).spawn().unwrap()
}

/// What it printed, in complete lines, and its exit code. `None` if it was killed.
pub fn end(mut child: Child) -> (Vec<String>, Option<i32>) {
    let mut text = String::new();
    let mut output = child.stdout.take().unwrap();
    output.read_to_string(&mut text).unwrap();
    let code = child.wait().unwrap().code();
    let complete = text.rfind('\n').map_or(0, |end| end + 1);
    (text[..complete].lines().map(String::from).collect(), code)
}

/// The kind and the amount of each event: 1 opened, 2 deposited, 3 withdrew.
pub type Events = Vec<(u32, i64)>;

pub struct Transfers {
    /// What it prints, computed without it.
    pub lines: Vec<String>,
    /// The balances after the last line.
    pub balances: [i64; 4],
    /// The events of each account after this many lines.
    pub events: Vec<[Events; 4]>,
}

impl Transfers {
    pub fn new() -> Self {
        let mut all = Self {
            lines: vec![],
            balances: [0; 4],
            events: vec![Default::default()],
        };
        for i in 0..4 {
            all.step(format!("open {i} committed"), &[(i, 1, 0)]);
            all.step(format!("first {i} committed"), &[(i, 2, 100)]);
        }
        for i in 0..40usize {
            let from = i % 4;
            let to = (from + 1 + i % 3) % 4;
            let amount = i as i64 * 37 % 90 + 1;
            if amount > all.balances[from] {
                all.step(format!("transfer {i} refused 0 insufficient funds"), &[]);
                continue;
            }
            let events = [(from, 3, amount), (to, 2, amount)];
            all.step(format!("transfer {i} committed"), &events);
        }
        all
    }

    fn step(&mut self, line: String, events: &[(usize, u32, i64)]) {
        let mut now = self.events.last().unwrap().clone();
        for (account, kind, amount) in events {
            now[*account].push((*kind, *amount));
            self.balances[*account] += if *kind == 3 { -amount } else { *amount };
        }
        self.lines.push(line);
        self.events.push(now);
    }
}
