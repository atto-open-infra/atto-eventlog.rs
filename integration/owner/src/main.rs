//! `atto-eventlog-owner <directory> <program> [argument...]`
//!
//! Runs a program whose actors own journal streams, and does their reading and
//! saving. The two talk in lines over the program's stdin and stdout, which
//! README.md describes. The program decides. This process only carries.
mod config;

use atto_eventlog::{Append, Appended, Error as Refusal, Event};
use atto_eventlog_net::Stream;
use std::collections::HashMap;
use std::io::{self, BufRead, BufReader, Write};
use std::process::{exit, Child, ChildStdin, Command, Stdio};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;

/// Events sent before the program confirms them, so that a mailbox can hold them.
const PAGE: u32 = 256;
/// Commands that one stream may have waiting, for the same reason.
const WAITING: usize = 64;
/// Bytes in a customer's line. The journal accepts longer IDs and requests, so
/// no customer can make it refuse and close a stream.
const MAX_LINE: usize = 128;
/// Every event is text that only the program understands.
const TEXT: u32 = 1;

/// What a program says about one stream: the words after its name.
type Said = (String, Vec<String>);

#[derive(Default)]
struct Desk {
    open: bool,
    waiting: usize,
}

struct Shared {
    program: Mutex<ChildStdin>,
    desks: Mutex<HashMap<String, Desk>>,
    changed: Condvar,
}

impl Shared {
    fn tell(&self, lines: &str) {
        let mut program = self.program.lock().unwrap();
        if program.write_all(lines.as_bytes()).is_err() {
            stop("the program no longer reads");
        }
    }

    /// Change one stream's desk and wake those who wait for it.
    fn desk<T>(&self, name: &str, change: impl FnOnce(&mut Desk) -> T) -> T {
        let mut desks = self.desks.lock().unwrap();
        let result = change(desks.get_mut(name).expect("a configured stream"));
        self.changed.notify_all();
        result
    }

    fn wait(&self, ready: impl Fn(&Desk) -> bool) {
        let mut desks = self.desks.lock().unwrap();
        while !desks.values().all(&ready) {
            desks = self.changed.wait(desks).unwrap();
        }
    }
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [dir, program, rest @ ..] = &args[..] else {
        eprintln!("usage: atto-eventlog-owner <directory> <program> [argument...]");
        exit(2);
    };
    let streams = config::read(dir.as_ref()).unwrap_or_else(|error| stop(&error));
    let mut child = Command::new(program)
        .args(rest)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap_or_else(|error| stop(&format!("{program}: {error}")));
    let output = child.stdout.take().unwrap();
    let names = streams.iter().map(|(n, _)| (n.clone(), Desk::default()));
    let shared = Arc::new(Shared {
        program: Mutex::new(child.stdin.take().unwrap()),
        desks: Mutex::new(names.collect()),
        changed: Condvar::new(),
    });
    let mut inboxes = HashMap::new();
    for (name, stream) in streams {
        let (tx, rx) = channel();
        inboxes.insert(name.clone(), tx);
        let shared = shared.clone();
        thread::spawn(move || {
            let error = own(&name, stream, &rx, &shared).unwrap_err();
            shared.tell(&format!("lost {name}\n"));
            print(&format!("lost {name} {error}"));
            // Commands still get an answer, which is now `closed`.
            shared.desk(&name, |desk| desk.open = true);
        });
    }
    let listener = shared.clone();
    thread::spawn(move || listen(child, BufReader::new(output), &inboxes, &listener));

    shared.wait(|desk| desk.open);
    for line in io::stdin().lock().lines() {
        ask(&line.unwrap_or_else(|e| stop(&e.to_string())), &shared);
    }
    shared.wait(|desk| desk.waiting == 0);
}

/// Take the stream, let the program read all of it, then save what it asks to
/// save. Returns only when this process can no longer be sure of the stream.
fn own(
    name: &str,
    mut stream: Stream,
    inbox: &Receiver<Said>,
    shared: &Shared,
) -> Result<(), String> {
    let (epoch, head) = stream.take().map_err(|e| format!("{e:?}"))?;
    let mut at = 0;
    loop {
        let mut lines = String::new();
        for saved in stream.read(at, PAGE).map_err(|e| format!("{e:?}"))? {
            let event = saved.event;
            let text = String::from_utf8(event.payload).ok().filter(|t| word(t));
            let text = text.filter(|_| (event.kind, event.schema) == (TEXT, 1));
            lines += &format!("event {name} {}\n", text.ok_or("not a text event")?);
            at = saved.sequence;
        }
        shared.tell(&format!("{lines}page {name}\n"));
        match hear(inbox)? {
            (kind, words) if kind == "at" && words == [at.to_string()] => {}
            other => return Err(format!("expected position {at}, got {other:?}")),
        }
        if at >= head {
            break;
        }
    }
    shared.tell(&format!("ready {name}\n"));
    print(&format!("open {name} {at}"));
    shared.desk(name, |desk| desk.open = true);
    loop {
        let (kind, words) = hear(inbox)?;
        let [id, expected, request, event, receipt] = &words[..] else {
            return Err(format!("the program said {kind} {words:?}"));
        };
        let event = (event != "-").then(|| Event {
            kind: TEXT,
            schema: 1,
            payload: event.clone().into_bytes(),
        });
        let result = stream.append(&Append {
            epoch,
            expected: expected.parse().map_err(|_| "not a position")?,
            operation: id,
            request: request.as_bytes(),
            events: event.as_slice(),
            receipt: receipt.as_bytes(),
            outbox: &[],
        });
        let answer = match result {
            Ok(Appended::Committed(_)) => format!("saved {name} {id}\n"),
            Ok(Appended::Replayed(first)) => {
                let first = String::from_utf8(first.reply).ok().filter(|t| word(t));
                format!(
                    "repeated {name} {id} {}\n",
                    first.ok_or("not a text receipt")?
                )
            }
            Err(atto_eventlog_net::Error::Refused(Refusal::OperationConflict)) => {
                format!("conflict {name} {id}\n")
            }
            Err(error) => return Err(format!("{error:?}")),
        };
        shared.tell(&answer);
    }
}

fn hear(inbox: &Receiver<Said>) -> Result<Said, String> {
    let said = inbox.recv().map_err(|_| "the program ended")?;
    match said.0.as_str() {
        "at" | "append" => Ok(said),
        _ => Err(format!("the program said {} {}", said.0, said.1.join(" "))),
    }
}

/// Carry the program's lines to the streams and to the customers.
fn listen(
    mut child: Child,
    output: impl BufRead,
    inboxes: &HashMap<String, Sender<Said>>,
    shared: &Shared,
) {
    for line in output.lines().map_while(Result::ok) {
        let mut words = line.split(' ').map(String::from);
        let (kind, name) = (words.next(), words.next());
        let (Some(kind), Some(inbox)) = (kind, name.as_ref().and_then(|n| inboxes.get(n))) else {
            stop(&format!("the program said {line}"));
        };
        if kind == "reply" {
            print(line.strip_prefix("reply ").unwrap());
            let asked = shared.desk(&name.unwrap(), |desk| {
                let asked = desk.waiting > 0;
                desk.waiting -= usize::from(asked);
                asked
            });
            if !asked {
                stop(&format!("nobody asked for: {line}"));
            }
        } else {
            // Fails only after the stream is lost, when nobody needs it.
            let _ = inbox.send((kind, words.collect()));
        }
    }
    let status = child.wait().map(|s| s.to_string()).unwrap_or_default();
    stop(&format!("the program ended: {status}"));
}

/// A customer's line: stream, command ID, and the words that the program expects.
fn ask(line: &str, shared: &Shared) {
    let words: Vec<&str> = line.split(' ').collect();
    let known = words.len() > 2 && shared.desks.lock().unwrap().contains_key(words[0]);
    if !known || line.len() > MAX_LINE || !words.iter().all(|w| word(w)) {
        return print(&format!("unreadable {line}"));
    }
    let full = shared.desk(words[0], |desk| {
        let full = desk.waiting == WAITING;
        desk.waiting += usize::from(!full);
        full
    });
    match full {
        true => print(&format!("{} {} busy", words[0], words[1])),
        false => shared.tell(&format!("ask {line}\n")),
    }
}

/// Text that stays one word in a line.
fn word(text: &str) -> bool {
    !text.is_empty() && text.chars().all(|c| c.is_ascii_graphic())
}

fn print(line: &str) {
    // Nobody left to tell. The journal still has everything that was saved.
    if writeln!(io::stdout().lock(), "{line}").is_err() {
        exit(1);
    }
}

/// End now. Whatever is not saved was not answered, so nothing is lost.
fn stop(why: &str) -> ! {
    eprintln!("stopped: {why}");
    exit(1)
}
