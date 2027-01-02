//! A node makes backups by itself, and restores each one as a test.
mod support;

use atto_eventlog_net::restore;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{SystemTime, UNIX_EPOCH};
use support::*;

/// Not a test by itself: the others run this binary again as a node.
#[test]
fn node_process() {
    support::node_process();
}

/// Start node 4 again with these lines in its configuration.
fn configure(cluster: &mut Cluster, lines: &str) {
    let conf = cluster.dir(4).join("node.conf");
    let old = std::fs::read_to_string(&conf).unwrap();
    std::fs::write(conf, format!("{old}{lines}\n")).unwrap();
    cluster.kill(4);
    cluster.start(4);
}

fn names(dir: &Path) -> Vec<String> {
    let all = std::fs::read_dir(dir).unwrap();
    let mut all: Vec<_> = all
        .map(|file| file.unwrap().file_name().into_string().unwrap())
        .collect();
    all.sort();
    all
}

/// The names with this ending, once there are `count` and nothing is in progress.
fn complete(dir: &Path, end: &str, count: usize) -> Vec<PathBuf> {
    eventually(&format!("{count} files .{end}"), || {
        let all = names(dir);
        let done: Vec<_> = all.iter().filter(|name| name.ends_with(end)).collect();
        let busy = all.iter().any(|name| name.ends_with(".part"));
        (!busy && done.len() == count).then(|| done.iter().map(|name| dir.join(name)).collect())
    })
}

fn now() -> u64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    now.as_secs()
}

fn write(cluster: &Cluster, owner: &mut atto_eventlog_net::Stream, epoch: i64, heads: [i64; 2]) {
    for head in heads[0]..heads[1] {
        add(owner, epoch, head, &format!("op{}", head + 1)).unwrap();
    }
    cluster.reaches(4, owner.client.seen());
}

#[test]
fn a_node_makes_tested_backups_through_a_program_and_keeps_the_newest() {
    let mut cluster = Cluster::new(&["acme"], 16);
    let mut owner = cluster.stream("acme", 1);
    let (epoch, _) = owner.take().unwrap();
    write(&cluster, &mut owner, epoch, [0, 30]);
    let dir = cluster.root.path().join("backups");
    std::fs::create_dir(&dir).unwrap();
    // Nothing of this is a complete backup of node 4.
    let others = [
        "accounts-3-1000000001.backup",
        "accounts-4-5-1000000001.backup",
        "accounts-4-notes.backup",
    ];
    let older = [
        "accounts-4-1000000001.backup",
        "accounts-4-1000000002.backup",
    ];
    for name in others.iter().chain(&older) {
        std::fs::write(dir.join(name), "x").unwrap();
    }
    std::fs::write(dir.join("accounts-4-1000000003.part"), "x").unwrap();
    std::fs::create_dir(cluster.dir(4).join("backup-test")).unwrap();
    let lines = format!(
        "backup {} 1 2\nbackup_through gzip -c\nmetrics numbers.prom",
        dir.display()
    );
    configure(&mut cluster, &lines);

    // One is made at once, and the oldest goes.
    let first = eventually("the first backup", || {
        let all = names(&dir);
        let busy = all.iter().any(|name| name.ends_with(".part"));
        let new = all
            .iter()
            .find(|n| n.starts_with("accounts-4-1") && n.as_str() > older[1]);
        let new = new.filter(|_| !busy && all.len() == others.len() + 2)?;
        Some(dir.join(new))
    });
    assert!(!dir.join(older[0]).exists() && dir.join(older[1]).exists());
    assert!(others.iter().all(|name| dir.join(name).exists()));
    // The next is due an hour later.
    std::thread::sleep(std::time::Duration::from_secs(7));
    assert_eq!(names(&dir).len(), others.len() + 2);

    write(&cluster, &mut owner, epoch, [30, 50]);
    let hour_ago = dir.join(format!("accounts-4-{}.backup", now() - 3601));
    std::fs::rename(&first, &hour_ago).unwrap();
    let second = eventually("the second backup", || {
        let all = names(&dir);
        let busy = all.iter().any(|name| name.ends_with(".part"));
        let new = all.iter().find(|name| {
            let path = dir.join(name);
            name.starts_with("accounts-4-1") && path > hour_ago && name.ends_with(".backup")
        });
        new.filter(|_| !busy).map(|name| dir.join(name))
    });
    eventually("the oldest is deleted", || {
        (!dir.join(older[1]).exists()).then_some(())
    });
    assert!(hour_ago.exists());
    assert!(!cluster.dir(4).join("backup-test").exists());
    let log = cluster.log(4);
    assert!(log.contains("restored as a test"), "{log}");
    eventually("the number", || {
        let text = std::fs::read_to_string(cluster.dir(4).join("numbers.prom")).ok()?;
        let line = text
            .lines()
            .find(|l| l.starts_with("atto_eventlog_backup_seconds{"))?;
        let at: u64 = line.rsplit_once(' ')?.1.parse().ok()?;
        second.to_str()?.contains(&at.to_string()).then_some(())
    });

    // The program changed it, and the other way round it is a backup.
    let packed = std::fs::read(&second).unwrap();
    assert_eq!(packed[..2], [0x1f, 0x8b]);
    let plain = Command::new("gzip")
        .arg("-dc")
        .arg(&second)
        .output()
        .unwrap();
    assert!(plain.status.success());
    let file = cluster.root.path().join("plain");
    std::fs::write(&file, plain.stdout).unwrap();
    for id in 1..=5 {
        cluster.kill(id);
        for name in ["raft.db", "journal.db"] {
            for more in ["", "-wal", "-shm"] {
                let _ = std::fs::remove_file(cluster.dir(id).join(format!("{name}{more}")));
            }
        }
        restore(&cluster.dir(id), &file, "1").unwrap();
    }
    (1..=5).for_each(|id| cluster.start(id));
    let (_, head) = owner.take().unwrap();
    assert_eq!(head, 50);
    let all: Vec<_> = (1..=50).map(|n| format!("op{n}")).collect();
    assert_eq!(payloads(&mut owner), all);
}

/// What the README says, with the real program.
#[test]
#[ignore = "needs the programs age and age-keygen"]
fn only_the_private_key_opens_a_backup_that_went_through_age() {
    let mut cluster = Cluster::new(&["acme"], 16);
    let mut owner = cluster.stream("acme", 1);
    let (epoch, _) = owner.take().unwrap();
    write(&cluster, &mut owner, epoch, [0, 20]);
    let root = cluster.root.path().to_owned();
    let key = |name: &str| {
        let made = Command::new("age-keygen").output().unwrap();
        let text = String::from_utf8(made.stdout).unwrap();
        std::fs::write(root.join(name), &text).unwrap();
        let line = text.lines().find_map(|l| l.strip_prefix("# public key: "));
        line.unwrap().to_owned()
    };
    let (public, _) = (key("key.txt"), key("other.txt"));
    let dir = root.join("backups");
    std::fs::create_dir(&dir).unwrap();
    let lines = format!(
        "backup {} 1 1\nbackup_through age -r {public}",
        dir.display()
    );
    configure(&mut cluster, &lines);
    let file = complete(&dir, ".backup", 1).remove(0);
    let bytes = std::fs::read(&file).unwrap();
    assert!(bytes.starts_with(b"age-encryption.org/v1"));

    let new = root.join("new");
    std::fs::create_dir(&new).unwrap();
    for file in std::fs::read_dir(cluster.dir(1)).unwrap() {
        let file = file.unwrap().path();
        if file.extension().is_some_and(|e| e == "der" || e == "conf") {
            std::fs::copy(&file, new.join(file.file_name().unwrap())).unwrap();
        }
    }
    let restore_with = |key: &str| {
        let mut age = Command::new("age")
            .args(["-d", "-i"])
            .args([root.join(key), file.clone()])
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let out = Command::new(env!("CARGO_BIN_EXE_atto-eventlog-net"))
            .args([
                "restore".as_ref(),
                new.as_os_str(),
                "-".as_ref(),
                "1".as_ref(),
            ])
            .stdin(age.stdout.take().unwrap())
            .output()
            .unwrap();
        age.wait().unwrap();
        out
    };
    let refused = restore_with("other.txt");
    assert!(!refused.status.success() && !new.join("journal.db").exists());
    let done = restore_with("key.txt");
    let told = String::from_utf8(done.stdout).unwrap();
    assert!(
        done.status.success() && told.contains("goes on at"),
        "{told}"
    );
    let mut replica = atto_eventlog::Replica::open(new.join("journal.db"), "accounts").unwrap();
    assert_eq!(replica.read(&stream("acme", 1), 0, 100).unwrap().len(), 20);
}

#[test]
fn a_failed_backup_leaves_the_old_ones_and_the_node_alone() {
    let mut cluster = Cluster::new(&["acme"], 16);
    let mut owner = cluster.stream("acme", 1);
    let (epoch, _) = owner.take().unwrap();
    write(&cluster, &mut owner, epoch, [0, 5]);
    let dir = cluster.root.path().join("backups");
    let line = format!("backup {} 1 1", dir.display());
    // The disk is not mounted.
    configure(&mut cluster, &line);
    eventually("a line about the directory", || {
        cluster.log(4).contains("backup: ").then_some(())
    });
    assert!(!dir.exists());
    // The program takes everything and then fails.
    std::fs::create_dir(&dir).unwrap();
    let old = [
        "accounts-4-1000000001.backup",
        "accounts-4-1000000002.backup",
    ];
    for name in old {
        std::fs::write(dir.join(name), "x").unwrap();
    }
    configure(&mut cluster, "backup_through grep atto-eventlog-not-there");
    eventually("a line about the program", || {
        cluster.log(4).contains("grep failed").then_some(())
    });
    assert_eq!(names(&dir), old);
    write(&cluster, &mut owner, epoch, [5, 10]);
    assert!(cluster.running(4));
}

#[test]
fn without_room_for_the_test_there_is_a_backup_that_says_so() {
    let mut cluster = Cluster::new(&["acme"], 16);
    let dir = cluster.root.path().join("backups");
    std::fs::create_dir(&dir).unwrap();
    let old = dir.join("accounts-4-1000000001.backup");
    std::fs::write(&old, "x").unwrap();
    // More than any disk has.
    let lines = format!("backup {} 1 1\nreserve 1000000000000", dir.display());
    configure(&mut cluster, &lines);
    complete(&dir, ".untested", 1);
    eventually("a line", || {
        cluster.log(4).contains("NOT tested").then_some(())
    });
    // The only tested one stays, although there is a newer one.
    assert!(old.exists());
}
