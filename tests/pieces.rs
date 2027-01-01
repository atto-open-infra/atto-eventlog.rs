//! Compressed commands give the same history as before, or none if they are damaged.
mod support;
use atto_eventlog::{backup, *};
use std::path::Path;
use support::{append, event, stream};

type Log = Vec<(u64, Vec<u8>)>;

fn open(path: &Path) -> Replica {
    Replica::open(path, "g").unwrap()
}

/// 40 entries. Some are empty, and one command is far longer than the others.
fn log() -> Log {
    let (s, mut head) = (stream(1), 0);
    let entry = |index: u64| {
        let command = match index {
            3 => command::acquire(&s, 0),
            n if n < 3 || n % 7 == 0 || n == 40 => vec![],
            n => {
                let size = if n == 20 { MAX_ITEM } else { n as usize };
                let (operation, events) = (format!("op{n}"), vec![event(&vec![n as u8; size]); 2]);
                head += 2;
                command::append(&s, &append(3, head - 2, &operation, &events)).unwrap()
            }
        };
        (index, command)
    };
    (1..=40).map(entry).collect()
}

fn history(r: &Replica, mut after: u64, through: u64) -> Log {
    let mut all = vec![];
    loop {
        let page = r.history(after, through).unwrap();
        let Some((last, _)) = page.last() else {
            return all;
        };
        after = *last;
        all.extend(page);
    }
}

fn saved(path: &Path) -> Vec<u8> {
    let mut bytes = vec![];
    backup::save(path, &mut bytes).unwrap();
    bytes
}

fn db(path: &Path) -> rusqlite::Connection {
    rusqlite::Connection::open(path).unwrap()
}

fn count(path: &Path, what: &str) -> i64 {
    let sql = format!("SELECT {what}");
    db(path).query_row(&sql, [], |r| r.get(0)).unwrap()
}

#[test]
fn packing_changes_nothing_that_can_be_read() {
    let dir = tempfile::tempdir().unwrap();
    let log = log();
    let commands: Log = log.iter().filter(|e| !e.1.is_empty()).cloned().collect();
    // The image after each entry, from a replica that never packs.
    let mut plain = open(&dir.path().join("plain"));
    let mut images = vec![plain.image()];
    for entry in &log {
        plain.apply(std::slice::from_ref(entry)).unwrap();
        images.push(plain.image());
    }
    let events = plain.read(&stream(1), 0, 1000).unwrap();
    let whole = saved(&dir.path().join("plain"));
    let (image, level) = (plain.image(), plain.level());
    let check = |keep: u64, size: u32| {
        let path = dir.path().join(format!("{keep}-{size}"));
        let mut r = open(&path);
        // In the middle and at the end, and opened again in between.
        for part in log.chunks(25) {
            r.apply(part).unwrap();
            while r.pack(keep, size).unwrap() {}
            assert!(!r.pack(keep, size).unwrap());
            drop(r);
            r = open(&path);
        }
        let left = count(&path, "count(*) FROM commits") as u64;
        match size > commands.len() as u32 {
            true => assert_eq!(left, commands.len() as u64),
            false => assert!(
                (keep..keep + u64::from(size)).contains(&left),
                "{left} left"
            ),
        }
        assert_eq!((r.image(), r.level()), (image.clone(), level));
        assert_eq!(r.read(&stream(1), 0, 1000).unwrap(), events);
        assert_eq!(saved(&path), whole, "keep {keep}, {size} in a piece");
        for (at, image) in images.iter().enumerate() {
            assert!(r.covers(image).unwrap(), "index {at}");
            let mut wrong = image.clone();
            wrong[20] ^= 1;
            assert!(matches!(r.covers(&wrong), Err(Error::HistoryMismatch)));
            for through in [at, 21, 40] {
                let wanted = commands
                    .iter()
                    .filter(|(index, _)| (at as u64 + 1..=through as u64).contains(index));
                let found = history(&r, at as u64, through as u64);
                assert!(found.iter().eq(wanted), "{at} to {through}");
            }
            if at % 13 != 4 {
                continue;
            }
            let mut copy = open(&dir.path().join(format!("{keep}-{size}-{at}")));
            copy.apply(&log[..at]).unwrap();
            copy.catch_up(&r.image(), |after, through| r.history(after, through))
                .unwrap();
            assert_eq!(copy.image(), r.image());
        }
        // It goes on, and a repeated operation is still known.
        let again = command::append(&stream(1), &append(3, 0, "op4", &[])).unwrap();
        let other = r.apply(&[(41, again)]).unwrap();
        assert!(matches!(
            other[..],
            [Outcome::Appended(Appended::Replayed(_))]
        ));
    };
    std::thread::scope(|scope| {
        for (keep, size) in [(0, 1), (0, 1000), (0, 32), (3, 4), (10, 7), (31, 1)] {
            let check = &check;
            scope.spawn(move || check(keep, size));
        }
    });
}

#[test]
fn a_damaged_piece_is_never_used() {
    let dir = tempfile::tempdir().unwrap();
    let damages = [
        "data=substr(data,1,length(data)-1)",
        "data=X'00'",
        "data=zeroblob(length(data))",
        "size=size+1",
        "size=1000000000",
        "first=first+1",
        "digest=zeroblob(32)",
        "data=(SELECT data FROM pieces ORDER BY last DESC LIMIT 1)",
    ];
    for (n, damage) in damages.iter().enumerate() {
        let path = dir.path().join(n.to_string());
        let mut r = open(&path);
        r.apply(&log()).unwrap();
        while r.pack(0, 5).unwrap() {}
        let second = "(SELECT last FROM pieces ORDER BY last LIMIT 1 OFFSET 1)";
        let last = count(&path, second) as u64;
        let sql = format!("UPDATE pieces SET {damage} WHERE last={last}");
        assert!(db(&path).execute(&sql, []).is_err(), "pieces are permanent");
        db(&path)
            .execute_batch(&format!("DROP TRIGGER pieces_no_update; {sql};"))
            .unwrap();
        let bad = |result: Result<()>| {
            assert!(matches!(result, Err(Error::HistoryMismatch)), "{damage}");
        };
        let first = r.history(0, 40).unwrap();
        bad(r.history(first[4].0, 40).map(drop));
        bad(backup::save(&path, &mut vec![]).map(drop));
        let image = r.image();
        let mut copy = open(&dir.path().join(format!("{n}-copy")));
        bad(copy.catch_up(&image, |after, through| r.history(after, through)));
        assert_eq!(copy.applied(), 0);
    }
}

#[test]
fn a_damaged_command_is_not_packed() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("r");
    let mut r = open(&path);
    r.apply(&log()).unwrap();
    db(&path)
        .execute_batch(
            "DROP TRIGGER commits_no_update;
             UPDATE commits SET command=X'0106' WHERE idx=5;",
        )
        .unwrap();
    let before = count(&path, "count(*) FROM commits");
    assert!(matches!(r.pack(0, 4), Err(Error::HistoryMismatch)));
    assert_eq!(count(&path, "count(*) FROM commits"), before);
    assert_eq!(count(&path, "user_version FROM pragma_user_version"), 2);
}

#[test]
fn only_packed_commands_can_be_deleted_and_old_programs_refuse_the_file() {
    let dir = tempfile::tempdir().unwrap();
    let (path, plain) = (dir.path().join("r"), dir.path().join("plain"));
    let mut r = open(&path);
    r.apply(&log()).unwrap();
    let version = |path: &Path| count(path, "user_version FROM pragma_user_version");
    assert!(!r.pack(1000, 5).unwrap());
    // Programs from before accept exactly 2.
    assert_eq!(version(&path), 2);
    assert!(r.pack(0, 5).unwrap());
    assert_eq!(version(&path), 3);
    let db = db(&path);
    assert!(db.execute("DELETE FROM commits", []).is_err());
    assert!(db.execute("DELETE FROM commits WHERE idx=30", []).is_err());
    assert!(db.execute("DELETE FROM pieces", []).is_err());
    assert!(matches!(Journal::open(&path), Err(Error::Format)));
    // Other programs write plain journals themselves. Those stay at version 1.
    drop(Journal::open(&plain).unwrap());
    assert_eq!(version(&plain), 1);
    assert!(Journal::open(&plain).is_ok());
}

#[test]
fn shrinking_gives_space_back_and_keeps_everything() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("r");
    let mut r = open(&path);
    r.apply(&log()).unwrap();
    let (image, whole) = (r.image(), saved(&path));
    let events = r.read(&stream(1), 0, 1000).unwrap();
    // Somebody else has the file open.
    assert!(matches!(open(&path).shrink(0, 8), Err(Error::Storage(_))));
    assert_eq!(count(&path, "user_version FROM pragma_user_version"), 2);
    r.apply(&[(41, command::acquire(&stream(2), 0))]).unwrap();
    drop(r);

    let size = || std::fs::metadata(&path).unwrap().len();
    let before = size();
    open(&path).shrink(1, 8).unwrap();
    assert!(size() < before * 3 / 4, "{before} to {}", size());
    assert_eq!(count(&path, "freelist_count FROM pragma_freelist_count"), 0);
    assert_eq!(count(&path, "count(*) FROM commits"), 1);
    let mut r = open(&path);
    assert!(r.covers(&image).unwrap());
    assert_eq!(r.applied(), 41);
    assert_eq!(r.read(&stream(1), 0, 1000).unwrap(), events);
    let mut copy = open(&dir.path().join("copy"));
    copy.catch_up(&image, |after, through| r.history(after, through))
        .unwrap();
    assert_eq!(saved(&dir.path().join("copy")), whole);
    // Nothing is left to do, and that is fine too.
    drop(r);
    open(&path).shrink(1, 8).unwrap();
    assert_eq!(open(&path).applied(), 41);
}
