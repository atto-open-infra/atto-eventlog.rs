//! Giving a running node its clients, peers and certificates again. The operator's
//! command and the node talk through two files in the node's directory: whoever can
//! write there could change the configuration anyway.
use crate::Config;
use std::fs;
use std::io;
use std::path::Path;
use std::thread;
use std::time::{Duration, Instant, SystemTime};

const WAIT: Duration = Duration::from_secs(20);
const REQUEST: &str = "reload";
const ANSWER: &str = "reload.answer";

/// Write a file so that no one sees a part of it.
fn place(dir: &Path, name: &str, text: &str) -> io::Result<()> {
    let part = dir.join(format!("{name}.part"));
    fs::write(&part, text)?;
    fs::rename(part, dir.join(name))
}

/// Make the node in `dir` use the clients, peers and certificates that are there now.
/// Returns after it does: from then on it accepts nothing from others.
pub fn reload(dir: &Path) -> Result<String, String> {
    Config::read(dir)?;
    let text = |e: io::Error| format!("{}: {e}", dir.display());
    let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH);
    let mark = format!(
        "{}-{}",
        std::process::id(),
        now.map_or(0, |now| now.as_nanos())
    );
    place(dir, REQUEST, &mark).map_err(text)?;
    let end = Instant::now() + WAIT;
    while Instant::now() < end {
        let answer = fs::read_to_string(dir.join(ANSWER)).unwrap_or_default();
        // An older answer has another mark.
        if let Some((true, rest)) = answer.split_once('\n').map(|(m, rest)| (m == mark, rest)) {
            let _ = fs::remove_file(dir.join(ANSWER));
            return match rest.strip_prefix("done\n") {
                Some(done) => Ok(done.into()),
                None => Err(format!("nothing changed: {rest}")),
            };
        }
        thread::sleep(Duration::from_millis(20));
    }
    let _ = fs::remove_file(dir.join(REQUEST));
    Err("the node does not answer. It reads its configuration when it starts".into())
}

/// The mark of a request, if there is one. It is taken away.
pub(crate) fn asked(dir: &Path) -> Option<String> {
    let path = dir.join(REQUEST);
    let mark = fs::read_to_string(&path).ok()?;
    fs::remove_file(path).ok()?;
    Some(mark)
}

pub(crate) fn answer(dir: &Path, mark: &str, result: &Result<String, String>) {
    let text = match result {
        Ok(done) => format!("{mark}\ndone\n{done}"),
        Err(why) => format!("{mark}\n{why}"),
    };
    if let Err(error) = place(dir, ANSWER, &text) {
        eprintln!("cannot answer a reload: {error}");
    }
}
