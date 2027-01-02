//! Backups that a node makes by itself, each of them restored once as a test.
//!
//! The names of the files are the only state: whose they are, when they were begun
//! and whether the test was done. So a restart or a lost directory needs no care.
use crate::backup::{copy, finish};
use crate::space::Space;
use crate::Config;
use atto_eventlog::backup::{restore, Backup, MAX_NUMBER};
use atto_eventlog_raft::JOURNAL;
use std::fs;
use std::io::{self, BufReader, Read};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// The line `backup` in `node.conf`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Schedule {
    /// It must exist. Otherwise a disk that is not mounted would go unnoticed.
    pub dir: PathBuf,
    /// Seconds from the beginning of one to that of the next.
    pub every: u64,
    /// Older ones than these are deleted after the next good one.
    pub keep: usize,
}

/// Between two looks whether it is time.
const LOOK: Duration = Duration::from_secs(5);
const AFTER_FAILURE: Duration = Duration::from_secs(600);
/// Where the test happens, in the directory of the node: it is not encrypted.
const TEST: &str = "backup-test";
/// The test needs this many times the size of the journal, whose old commands are
/// compressed. It is one transaction, so most of it is there twice for a while.
const ROOM: u64 = 4;
/// Endings of complete files.
const TESTED: &str = "backup";
const UNTESTED: &str = "untested";
const PART: &str = "part";

/// Begin, if the configuration asks for it. The number is the time of the last
/// tested backup, or 0.
///
/// It has its own thread, because a directory on another machine can make it wait.
pub(crate) fn start(config: &Config) -> Option<Arc<AtomicU64>> {
    let schedule = config.backup.clone()?;
    let (config, last) = (config.clone(), Arc::new(AtomicU64::new(0)));
    let told = last.clone();
    thread::spawn(move || loop {
        let turn = turn(&config, &schedule);
        let tested = files(&config, &schedule).map(|all| newest_tested(&all));
        told.store(tested.ok().flatten().unwrap_or(0), Ordering::Release);
        match turn {
            Ok(None) => thread::sleep(LOOK),
            Ok(Some(line)) => eprintln!("backup: {line}"),
            Err(why) => {
                eprintln!("backup: {why}");
                thread::sleep(AFTER_FAILURE);
            }
        }
    });
    Some(last)
}

/// Make one if it is time.
fn turn(config: &Config, schedule: &Schedule) -> Result<Option<String>, String> {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    let now = now.unwrap_or_default().as_secs();
    let all = files(config, schedule)?;
    // One from the future does not count, or a wrong clock could stop them for years.
    let made = all.iter().filter(|(at, end)| end != PART && *at <= now);
    let last = made.map(|(at, _)| *at).max();
    if last.is_some_and(|at| now - at < schedule.every) {
        return Ok(None);
    }
    // What a process left here that was stopped.
    for (at, _) in all.iter().filter(|(_, end)| end == PART) {
        let _ = fs::remove_file(path(config, schedule, *at, PART));
    }
    let part = path(config, schedule, now, PART);
    let made = make(config, &part).inspect_err(|_| drop(fs::remove_file(&part)))?;
    let (end, why) = match &made.untested {
        None => (TESTED, "restored as a test".into()),
        Some(why) => (UNTESTED, format!("NOT tested: {why}")),
    };
    let file = path(config, schedule, now, end);
    finish(&part, &file)?;
    for (at, end) in extra(&files(config, schedule)?, schedule.keep) {
        let old = path(config, schedule, at, &end);
        fs::remove_file(&old).map_err(|e| format!("{}: {e}", old.display()))?;
    }
    let (name, index) = (file.display(), made.backup.index);
    Ok(Some(format!("{name} up to index {index}, {why}")))
}

struct Made {
    backup: Backup,
    /// Why it was not tested. A backup without a test is better than none.
    untested: Option<String>,
}

/// Write a backup to `part` and restore it at the same time.
fn make(config: &Config, part: &Path) -> Result<Made, String> {
    let dir = config.dir.join(TEST);
    let clean = || match fs::remove_dir_all(&dir) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => Err(format!("{}: {e}", dir.display())),
        _ => Ok(()),
    };
    clean()?;
    // The newest changes are in the second file.
    let size = |name: &str| fs::metadata(config.dir.join(name)).map_or(0, |data| data.len());
    let journal = size(JOURNAL) + size(&format!("{JOURNAL}-wal"));
    if Space::new(config).room(journal.saturating_mul(ROOM)) == Some(false) {
        let why = format!(
            "{} needs {ROOM} times the size of the journal as free space",
            config.dir.display()
        );
        return Ok(Made {
            backup: copy(config, part, &mut io::sink())?,
            untested: Some(why),
        });
    }
    let (input, mut output) = io::pipe().map_err(|e| e.to_string())?;
    let (saved, tested) = thread::scope(|scope| {
        let test = scope.spawn(|| test(input, &dir, &config.group));
        let saved = copy(config, part, &mut output);
        drop(output);
        (saved, test.join())
    });
    clean()?;
    let tested = tested.map_err(|_| "the test stopped")?;
    match (saved, tested) {
        (Ok(saved), Ok(tested)) if saved == tested => Ok(Made {
            backup: saved,
            untested: None,
        }),
        (Ok(_), Ok(_)) => Err("no backup: the test gave another history".into()),
        (Ok(_), Err(why)) => Err(format!("no backup: the test failed: {why}")),
        // Each can be the reason for the other.
        (Err(saving), Err(testing)) => Err(format!("{saving} (the test: {testing})")),
        (Err(why), Ok(_)) => Err(why),
    }
}

/// Run all commands again, as a restored group would.
fn test(input: impl Read, dir: &Path, group: &str) -> Result<Backup, String> {
    fs::create_dir(dir).map_err(|e| format!("{}: {e}", dir.display()))?;
    let mut input = BufReader::with_capacity(1 << 16, input);
    let restored = restore(&mut input, &dir.join(JOURNAL), group, MAX_NUMBER);
    restored.map(|one| one.backup).map_err(|e| e.to_string())
}

type Files = Vec<(u64, String)>;

/// The files of this node, and of no other node or group that uses the directory.
fn files(config: &Config, schedule: &Schedule) -> Result<Files, String> {
    let text = |e: io::Error| format!("{}: {e}", schedule.dir.display());
    let prefix = prefix(config);
    let mut all = vec![];
    for file in fs::read_dir(&schedule.dir).map_err(text)? {
        let name = file.map_err(text)?.file_name();
        all.extend(name.to_str().and_then(|name| parse(&prefix, name)));
    }
    Ok(all)
}

fn parse(prefix: &str, name: &str) -> Option<(u64, String)> {
    let (at, end) = name.strip_prefix(prefix)?.split_once('.')?;
    let digits = at.len() == 10 && at.bytes().all(|b| b.is_ascii_digit());
    let known = [TESTED, UNTESTED, PART].contains(&end);
    (digits && known).then(|| Some((at.parse().ok()?, end.into())))?
}

fn prefix(config: &Config) -> String {
    let plain = |b: &u8| b.is_ascii_alphanumeric() || b"-_".contains(b);
    let group = config.group.as_bytes().iter().map(|b| match plain(b) {
        true => char::from(*b).to_string(),
        false => format!("%{b:02X}"),
    });
    format!("{}-{}-", group.collect::<String>(), config.id)
}

fn path(config: &Config, schedule: &Schedule, at: u64, end: &str) -> PathBuf {
    let name = format!("{}{at:010}.{end}", prefix(config));
    schedule.dir.join(name)
}

fn newest_tested(all: &Files) -> Option<u64> {
    let tested = all.iter().filter(|(_, end)| end == TESTED);
    tested.map(|(at, _)| *at).max()
}

/// All but the newest `keep`. The newest tested one always stays.
fn extra(all: &Files, keep: usize) -> Files {
    let tested = newest_tested(all);
    let mut old: Files = all.iter().filter(|(_, end)| end != PART).cloned().collect();
    old.sort_by(|a, b| b.cmp(a));
    let mut old = old.split_off(keep.min(old.len()));
    old.retain(|(at, end)| end != TESTED || Some(*at) != tested);
    old
}

#[cfg(test)]
mod tests {
    use super::*;
    use atto_eventlog::Replica;

    #[test]
    fn only_names_of_this_node_count() {
        let yes = |prefix, name| parse(prefix, name).is_some();
        assert!(yes("a-1-", "a-1-1767312345.backup"));
        assert!(yes("a-1-", "a-1-1767312345.part"));
        // Group `a-1`, node 2.
        assert!(!yes("a-1-", "a-1-2-1767312345.backup"));
        for other in [
            "a-2-1767312345.backup",
            "a-1-1767312345.backup.age",
            "a-1-1767312345",
            "a-1-176731234.backup",
            "a-1-+767312345.backup",
            "a-1-notes.backup",
        ] {
            assert!(!yes("a-1-", other), "{other}");
        }
    }

    #[test]
    fn a_backup_that_cannot_be_restored_gets_no_name() {
        let (node, to) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let mut journal = Replica::open(node.path().join(JOURNAL), "accounts").unwrap();
        journal.apply(&[(1, vec![]), (2, vec![])]).unwrap();
        let schedule = Schedule {
            dir: to.path().into(),
            every: 3600,
            keep: 1,
        };
        let mut config = Config {
            id: 1,
            group: "accounts".into(),
            dir: node.path().into(),
            peer_address: String::new(),
            client_address: String::new(),
            peers: vec![],
            tenants: vec![],
            admins: vec![],
            keep: 1,
            reserve: Some(1),
            lease: Duration::ZERO,
            metrics: None,
            backup: None,
            backup_through: vec![],
            ca: vec![],
            cert: vec![],
            key: vec![],
        };
        let names = || {
            let all = fs::read_dir(to.path()).unwrap();
            all.map(|one| one.unwrap().file_name().into_string().unwrap())
                .collect::<Vec<_>>()
        };
        // Copying it works, but this group refuses it.
        config.group = "others".into();
        let why = turn(&config, &schedule).unwrap_err();
        assert!(
            why.contains("the test") && why.contains("another name"),
            "{why}"
        );
        assert_eq!(names(), Vec::<String>::new());
        config.group = "accounts".into();
        let line = turn(&config, &schedule).unwrap().unwrap();
        assert!(line.contains("up to index 2, restored as a test"), "{line}");
        assert!(names().len() == 1 && names()[0].ends_with(".backup"));
        assert!(!node.path().join(TEST).exists());
        assert_eq!(turn(&config, &schedule), Ok(None));
    }

    #[test]
    fn the_newest_stay_and_always_a_tested_one() {
        let all = |text: &str| -> Files {
            let one = |word: &str| {
                let (at, end) = word.split_at(1);
                let end = [PART, TESTED, UNTESTED]["ptu".find(end).unwrap()];
                (at.parse().unwrap(), end.into())
            };
            text.split_whitespace().map(one).collect()
        };
        assert_eq!(extra(&all("1t 2t"), 2), vec![]);
        assert_eq!(extra(&all("3t 1t 4u 2t 9p"), 2), all("2t 1t"));
        assert_eq!(extra(&all("1t 2t 3u 4u 5u"), 2), all("3u 1t"));
        assert_eq!(extra(&all("1u 2u 3u"), 1), all("2u 1u"));
    }
}
