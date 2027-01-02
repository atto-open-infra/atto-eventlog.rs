//! One commit for several streams: money moves between accounts, and never half.
mod support;
use atto_eventlog::*;
use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use support::{append, event, stream};

fn journal() -> (tempfile::TempDir, PathBuf, Journal) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("journal.db");
    let journal = Journal::open(&path).unwrap();
    (dir, path, journal)
}

fn raw(path: &Path, sql: &str) {
    let db = rusqlite::Connection::open(path).unwrap();
    db.execute_batch(sql).unwrap();
}

fn part<'a>(stream: &'a StreamId, epoch: i64, expected: i64, events: &'a [Event]) -> Part<'a> {
    Part {
        stream,
        epoch,
        expected,
        events,
        receipt: b"ok",
        outbox: &[],
    }
}

/// The change of a balance, and the transfer it belongs to.
fn moved(amount: i64, operation: &str) -> Vec<Event> {
    vec![event(
        &[&amount.to_be_bytes(), operation.as_bytes()].concat(),
    )]
}

fn history(j: &mut Journal, s: &StreamId) -> Vec<Recorded> {
    let mut all = Vec::new();
    loop {
        let page = j.read(s, all.len() as i64, MAX_PAGE).unwrap();
        if page.is_empty() {
            return all;
        }
        all.extend(page);
    }
}

fn changes(j: &mut Journal, s: &StreamId) -> Vec<(i64, String)> {
    let read = |r: Recorded| {
        let (amount, name) = r.event.payload.split_at(8);
        let amount = i64::from_be_bytes(amount.try_into().unwrap());
        (amount, String::from_utf8(name.to_vec()).unwrap())
    };
    history(j, s).into_iter().map(read).collect()
}

fn balance(j: &mut Journal, s: &StreamId) -> i64 {
    changes(j, s).iter().map(|(amount, _)| amount).sum()
}

#[test]
fn both_accounts_change_and_keep_their_receipts() {
    let (_dir, path, mut j) = journal();
    let (a, b) = (stream(1), stream(2));
    j.fence(&a, 3).unwrap();
    j.fence(&b, 7).unwrap();
    j.append(&b, append(7, 0, "first", &moved(5, "first")))
        .unwrap();
    let (out, into) = (moved(-20, "t"), moved(20, "t"));
    let mut to = part(&b, 7, 1, &into);
    let mail = [b"you got 20".to_vec()];
    (to.receipt, to.outbox) = (b"25", &mail);
    let done = j.append_all("t", b"20", &[part(&a, 3, 0, &out), to]);
    let AllAppended::Committed(receipts) = done.unwrap() else {
        panic!("not a retry")
    };
    assert_eq!(receipts.iter().map(|r| r.head).collect::<Vec<_>>(), [1, 2]);
    assert_eq!(receipts[1].reply, b"25");
    drop(j);
    let mut j = Journal::open(&path).unwrap();
    assert_eq!((balance(&mut j, &a), balance(&mut j, &b)), (-20, 25));
    assert_eq!(j.pending(&a, 3, 9).unwrap(), []);
    assert_eq!(j.pending(&b, 7, 9).unwrap()[0].payload, mail[0]);
    // The streams go on as usual.
    assert!(j
        .append(&a, append(3, 1, "next", &moved(1, "next")))
        .is_ok());
}

#[test]
fn one_refusal_stops_all_and_names_the_part() {
    let (_dir, _path, mut j) = journal();
    let (a, b, nobody) = (stream(1), stream(2), stream(3));
    j.fence(&a, 1).unwrap();
    j.fence(&b, 2).unwrap();
    let one = moved(1, "t");
    let good = part(&a, 1, 0, &one);
    let mut case = |bad: Part<'_>, fits: fn(&Error) -> bool| {
        for (parts, at) in [([good, bad], 1), ([bad, good], 0)] {
            let refused = j.append_all("t", b"r", &parts).unwrap_err();
            let Error::Part { part, error } = &refused else {
                panic!("{refused:?}")
            };
            assert!(*part == at && fits(error), "{refused}");
        }
        assert!(history(&mut j, &a).is_empty() && history(&mut j, &b).is_empty());
        let owners = [(&a, 1), (&b, 2)];
        assert_eq!(j.resolve_all("t", b"r", &owners).unwrap(), None);
    };
    case(part(&b, 1, 0, &one), |e| {
        matches!(e, Error::StaleEpoch { current: 2 })
    });
    case(part(&b, 2, 1, &one), |e| {
        matches!(e, Error::SequenceConflict { head: 0 })
    });
    case(part(&nobody, 1, 0, &one), |e| {
        matches!(e, Error::UnknownStream)
    });
    // The epoch of every part comes before the head of any part.
    let (moved_on, stale) = (part(&a, 1, 9, &one), part(&b, 1, 0, &one));
    assert!(matches!(
        j.append_all("t", b"r", &[moved_on, stale]),
        Err(Error::Part { part: 1, .. })
    ));
    assert!(j
        .append_all("t", b"r", &[good, part(&b, 2, 0, &one)])
        .is_ok());
}

#[test]
fn a_retry_in_any_order_and_by_new_owners_changes_nothing() {
    let (_dir, _path, mut j) = journal();
    let (a, b) = (stream(1), stream(2));
    j.fence(&a, 1).unwrap();
    j.fence(&b, 1).unwrap();
    let (out, into) = (moved(-5, "t"), moved(5, "t"));
    let first = j.append_all("t", b"5", &[part(&a, 1, 0, &out), part(&b, 1, 0, &into)]);
    let first = first.unwrap().receipts().to_vec();
    j.append(&b, append(1, 1, "later", &moved(1, "later")))
        .unwrap();
    j.fence(&b, 2).unwrap();
    let again = j.append_all("t", b"5", &[part(&b, 2, 2, &into), part(&a, 1, 0, &out)]);
    let back: Vec<_> = first.iter().rev().cloned().collect();
    assert_eq!(again.unwrap(), AllAppended::Replayed(back.clone()));
    let found = j.resolve_all("t", b"5", &[(&b, 2), (&a, 1)]).unwrap();
    assert_eq!(found, Some(back));
    assert_eq!((balance(&mut j, &a), balance(&mut j, &b)), (-5, 6));
    // A replaced owner learns nothing.
    for refused in [
        j.resolve_all("t", b"5", &[(&a, 1), (&b, 1)]).map(|_| ()),
        j.append_all("t", b"5", &[part(&a, 1, 0, &out), part(&b, 1, 0, &into)])
            .map(|_| ()),
    ] {
        assert!(
            matches!(refused, Err(Error::Part { part: 1, error }) if matches!(*error, Error::StaleEpoch { current: 2 }))
        );
    }
}

#[test]
fn an_operation_id_belongs_to_its_request_and_its_streams() {
    let (_dir, _path, mut j) = journal();
    let all = [stream(1), stream(2), stream(3)];
    for s in &all {
        j.fence(s, 1).unwrap();
    }
    let one = moved(1, "t");
    let of = |which: &[usize]| -> Vec<_> {
        let parts = which.iter().map(|n| part(&all[*n], 1, 1, &one));
        parts.collect()
    };
    let first: Vec<_> = of(&[0, 1])
        .into_iter()
        .map(|p| Part { expected: 0, ..p })
        .collect();
    j.append_all("t", b"r", &first).unwrap();
    let conflict = |r: Error| matches!(r, Error::Part { error, .. } if matches!(*error, Error::OperationConflict));
    // Another receiver, one more, one less, or another request.
    for (request, which) in [
        (b"r", &[0, 2][..]),
        (b"r", &[2, 1]),
        (b"r", &[0, 1, 2]),
        (b"r", &[0]),
        (b"x", &[0, 1]),
    ] {
        assert!(
            conflict(j.append_all("t", request, &of(which)).unwrap_err()),
            "{which:?}"
        );
        let owners: Vec<_> = which.iter().map(|n| (&all[*n], 1)).collect();
        assert!(conflict(j.resolve_all("t", request, &owners).unwrap_err()));
    }
    // An append to one stream is another request too, in both directions.
    let mut single = append(1, 1, "t", &one);
    single.request = b"r";
    assert!(matches!(
        j.append(&all[0], single),
        Err(Error::OperationConflict)
    ));
    single.expected = 0;
    j.append(&all[2], single).unwrap();
    assert!(conflict(j.append_all("t", b"r", &of(&[2])).unwrap_err()));
    for s in &all {
        assert_eq!(history(&mut j, s).len(), 1);
    }
}

#[test]
fn a_refused_command_is_refused_again() {
    let (_dir, _path, mut j) = journal();
    let (a, b) = (stream(1), stream(2));
    j.fence(&a, 1).unwrap();
    j.fence(&b, 1).unwrap();
    let mut parts = [part(&a, 1, 0, &[]), part(&b, 1, 0, &[])];
    (parts[0].receipt, parts[1].receipt) = (b"too little money", b"");
    let first = j.append_all("t", b"900", &parts).unwrap();
    // There is enough money now, but the answer was given.
    let rich = moved(1000, "salary");
    j.append(&a, append(1, 0, "salary", &rich)).unwrap();
    let (out, into) = (moved(-900, "t"), moved(900, "t"));
    let again = j.append_all("t", b"900", &[part(&a, 1, 1, &out), part(&b, 1, 0, &into)]);
    assert_eq!(
        again.unwrap(),
        AllAppended::Replayed(first.receipts().to_vec())
    );
    assert_eq!((balance(&mut j, &a), balance(&mut j, &b)), (1000, 0));
}

#[test]
fn a_failure_at_any_write_undoes_all_parts() {
    for (verb, table, id) in [
        ("INSERT", "events", "NEW.stream"),
        ("INSERT", "operations", "NEW.stream"),
        ("INSERT", "outbox", "NEW.stream"),
        ("UPDATE", "streams", "NEW.id"),
    ] {
        for failing in 1..=2 {
            let (_dir, path, mut j) = journal();
            let (a, b) = (stream(1), stream(2));
            j.fence(&a, 1).unwrap();
            j.fence(&b, 1).unwrap();
            let bad: String = stream(failing)
                .encode()
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect();
            raw(
                &path,
                &format!(
                    "CREATE TRIGGER fail BEFORE {verb} ON {table} WHEN {id}=x'{bad}'
                     BEGIN SELECT RAISE(ABORT,'injected'); END"
                ),
            );
            let (one, mail) = (moved(1, "t"), [b"mail".to_vec()]);
            let mut parts = [part(&a, 1, 0, &one), part(&b, 1, 0, &one)];
            (parts[0].outbox, parts[1].outbox) = (&mail, &mail);
            assert!(
                matches!(j.append_all("t", b"r", &parts), Err(Error::Storage(_))),
                "{table}"
            );
            for s in [&a, &b] {
                assert!(history(&mut j, s).is_empty(), "{table}");
                assert!(j.pending(s, 1, 9).unwrap().is_empty(), "{table}");
            }
            let owners = [(&a, 1), (&b, 1)];
            assert_eq!(j.resolve_all("t", b"r", &owners).unwrap(), None, "{table}");
            raw(&path, "DROP TRIGGER fail");
            assert!(j.append_all("t", b"r", &parts).is_ok(), "{table}");
        }
    }
}

#[test]
fn a_lost_receipt_is_damage_and_not_a_new_command() {
    let (_dir, path, mut j) = journal();
    let (a, b) = (stream(1), stream(2));
    j.fence(&a, 1).unwrap();
    j.fence(&b, 1).unwrap();
    let one = moved(1, "t");
    j.append_all("t", b"r", &[part(&a, 1, 0, &one), part(&b, 1, 0, &one)])
        .unwrap();
    raw(
        &path,
        "DROP TRIGGER operations_no_delete; DELETE FROM operations WHERE rowid=2",
    );
    let found = j.resolve_all("t", b"r", &[(&a, 1), (&b, 1)]);
    assert!(
        matches!(found, Err(Error::Part { part: 1, error }) if matches!(*error, Error::CorruptHistory { sequence: 1 }))
    );
    assert!(j
        .append_all("t", b"r", &[part(&a, 1, 1, &one), part(&b, 1, 1, &one)])
        .is_err());
    assert_eq!(history(&mut j, &b).len(), 1);
}

#[test]
fn limits_hold_for_the_whole_commit() {
    let (_dir, _path, mut j) = journal();
    let streams: Vec<_> = (0..=MAX_STREAMS as i64).map(stream).collect();
    for s in &streams {
        j.fence(s, 1).unwrap();
    }
    let (a, b) = (&streams[0], &streams[1]);
    let of = |events| [part(a, 1, 0, events), part(b, 1, 0, events)];
    let half = vec![event(b""); MAX_EVENTS / 2 + 1];
    let large = vec![event(&vec![0; MAX_ITEM]); MAX_BATCH / MAX_ITEM / 2];
    let mail = vec![vec![]; MAX_EVENTS / 2 + 1];
    let mut effects = of(&[]);
    (effects[0].outbox, effects[1].outbox) = (&mail, &mail);
    let everywhere: Vec<_> = streams.iter().map(|s| part(s, 1, 0, &[])).collect();
    let long = "x".repeat(MAX_OPERATION + 1);
    for (name, operation, parts) in [
        ("no stream", "t", &[][..]),
        (
            "a stream twice",
            "t",
            &[part(a, 1, 0, &[]), part(a, 1, 0, &[])],
        ),
        ("too many streams", "t", &everywhere),
        ("too many events", "t", &of(&half)),
        ("too many effects", "t", &effects),
        ("too many bytes", "t", &of(&large)),
        ("no ID", "", &of(&[])),
        ("long ID", &long, &of(&[])),
        ("negative head", "t", &[part(a, 1, -1, &[])]),
    ] {
        assert!(
            matches!(j.append_all(operation, b"r", parts), Err(Error::Limit)),
            "{name}"
        );
    }
    let long = vec![0; MAX_ITEM + 1];
    assert!(matches!(
        j.append_all("t", &long, &of(&[])),
        Err(Error::Limit)
    ));
    assert!(matches!(j.resolve_all("t", b"r", &[]), Err(Error::Limit)));
    for s in &streams {
        assert!(history(&mut j, s).is_empty());
    }
    assert!(j.append_all("t", b"r", &everywhere[..MAX_STREAMS]).is_ok());
    assert!(j.append_all("u", b"r", &of(&half[1..])).is_ok());
}

struct Lcg(u64);
impl Lcg {
    fn pick(&mut self, n: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (self.0 >> 33) % n
    }
    /// Different numbers below `n`, in any order.
    fn some(&mut self, n: u64) -> Vec<usize> {
        let mut all: Vec<_> = (0..n as usize).collect();
        for at in (1..all.len()).rev() {
            all.swap(at, self.pick(at as u64 + 1) as usize);
        }
        all.truncate(1 + self.pick(n) as usize);
        all
    }
}

#[test]
fn random_commits_match_the_model() {
    #[derive(Default, Clone)]
    struct Account {
        epoch: i64,
        events: Vec<Vec<u8>>,
        /// The streams and the request of each operation, and the head after it.
        operations: BTreeMap<String, (BTreeSet<usize>, u64, i64)>,
    }
    let mut reached = [0u32; 5];
    for seed in 1..=12 {
        let (_dir, path, mut j) = journal();
        let streams: Vec<_> = (0..4).map(stream).collect();
        let mut random = Lcg(seed);
        let mut model = vec![Account::default(); 4];
        for (s, m) in streams.iter().zip(&mut model) {
            (_, m.epoch) = (j.fence(s, 1).unwrap(), 1);
        }
        for _ in 0..200 {
            if random.pick(10) == 0 {
                let n = random.pick(4) as usize;
                model[n].epoch += 1;
                j.fence(&streams[n], model[n].epoch).unwrap();
                j = Journal::open(&path).unwrap();
                continue;
            }
            let which = random.some(4);
            let set: BTreeSet<_> = which.iter().copied().collect();
            let (name, request) = (format!("op{}", random.pick(60)), random.pick(8) / 7);
            let events: Vec<Vec<_>> = which
                .iter()
                .map(|_| {
                    (0..random.pick(3))
                        .map(|_| event(&random.pick(1000).to_be_bytes()))
                        .collect()
                })
                .collect();
            // Mostly the right epoch and head.
            let off: Vec<_> = which
                .iter()
                .map(|_| (random.pick(12) == 0, random.pick(8) == 0))
                .collect();
            let parts: Vec<_> = (which.iter().zip(&events).zip(&off))
                .map(|((n, events), (epoch, head))| {
                    let m = &model[*n];
                    let expected = m.events.len() as i64 + i64::from(*head);
                    part(&streams[*n], m.epoch - i64::from(*epoch), expected, events)
                })
                .collect();
            let result = j.append_all(&name, &request.to_be_bytes(), &parts);
            let stale = off.iter().position(|(epoch, _)| *epoch);
            let moved = off.iter().position(|(_, head)| *head);
            let known: Vec<_> = which
                .iter()
                .map(|n| model[*n].operations.get(&name))
                .collect();
            let other = |k: &Option<&(BTreeSet<usize>, u64, i64)>| {
                k.is_some_and(|(s, r, _)| *s != set || *r != request)
            };
            let refused = |at: usize, fits: fn(&Error) -> bool| matches!(&result, Err(Error::Part { part, error }) if *part == at && fits(error));
            let case = if let Some(at) = stale {
                assert!(refused(at, |e| matches!(e, Error::StaleEpoch { .. })));
                0
            } else if let Some(at) = known.iter().position(other) {
                assert!(refused(at, |e| matches!(e, Error::OperationConflict)));
                1
            } else if known[0].is_some() {
                let heads: Vec<_> = known.iter().map(|k| k.unwrap().2).collect();
                let Ok(AllAppended::Replayed(receipts)) = &result else {
                    panic!("{result:?}")
                };
                assert!(receipts.iter().map(|r| r.head).eq(heads));
                2
            } else if let Some(at) = moved {
                assert!(refused(at, |e| matches!(e, Error::SequenceConflict { .. })));
                3
            } else {
                let Ok(AllAppended::Committed(receipts)) = &result else {
                    panic!("{result:?}")
                };
                for ((n, events), receipt) in which.iter().zip(&events).zip(receipts) {
                    let m = &mut model[*n];
                    m.events.extend(events.iter().map(|e| e.payload.clone()));
                    let head = m.events.len() as i64;
                    assert_eq!((receipt.head, receipt.events), (head, events.len() as i64));
                    m.operations
                        .insert(name.clone(), (set.clone(), request, head));
                }
                4
            };
            reached[case] += 1;
        }
        for (s, m) in streams.iter().zip(&model) {
            let stored: Vec<_> = history(&mut j, s)
                .into_iter()
                .map(|r| r.event.payload)
                .collect();
            assert_eq!(stored, m.events, "seed {seed}");
        }
    }
    assert!(reached.iter().all(|n| *n > 20), "{reached:?}");
}

/// What the accounts must look like, whatever happened: each transfer is in all of its
/// accounts or in none. Gives the transfers that are stored.
fn check(j: &mut Journal, accounts: &[StreamId]) -> BTreeSet<String> {
    let mut transfers: BTreeMap<String, (i64, usize)> = BTreeMap::new();
    for s in accounts {
        let mut left = 0;
        for (amount, name) in changes(j, s) {
            left += amount;
            assert!(left >= 0, "{name} took more than there was");
            let sum = transfers.entry(name).or_default();
            *sum = (sum.0 + amount, sum.1 + 1);
        }
    }
    let start = transfers.remove("start").unwrap();
    assert_eq!(start, (100 * accounts.len() as i64, accounts.len()));
    for (name, (sum, parts)) in &transfers {
        // The name ends with the number of accounts.
        let wanted = name.rsplit('/').next().unwrap();
        assert!(*sum == 0 && parts.to_string() == wanted, "{name}: {sum}");
    }
    transfers.into_keys().collect()
}

/// Gives everybody 100, unless that was done before.
fn start(j: &mut Journal, accounts: &[StreamId], epoch: i64) {
    let gift = moved(100, "start");
    let parts: Vec<_> = accounts
        .iter()
        .map(|s| part(s, epoch, j.fence(s, epoch).unwrap(), &gift))
        .collect();
    j.append_all("start", b"100", &parts).unwrap();
}

/// Moves money from the first account to the others. Gives the operation ID once the
/// transfer or its refusal is stored, and `None` if another thread was faster.
fn transfer(
    j: &mut Journal,
    accounts: &[StreamId],
    epoch: i64,
    which: &[usize],
    amount: i64,
    name: &str,
) -> Option<String> {
    let name = format!("{name}/{}", which.len());
    let seen: Vec<_> = which.iter().map(|n| changes(j, &accounts[*n])).collect();
    let others = which.len() as i64 - 1;
    let enough = seen[0].iter().map(|(a, _)| a).sum::<i64>() >= amount * others;
    let events: Vec<_> = (0..which.len())
        .map(|at| match (enough, at) {
            (false, _) => vec![],
            (true, 0) => moved(-amount * others, &name),
            (true, _) => moved(amount, &name),
        })
        .collect();
    let parts: Vec<_> = (which.iter().zip(&seen).zip(&events))
        .map(|((n, seen), events)| part(&accounts[*n], epoch, seen.len() as i64, events))
        .collect();
    loop {
        match j.append_all(&name, name.as_bytes(), &parts) {
            Ok(_) => return Some(name),
            Err(Error::Part { error, .. }) if matches!(*error, Error::SequenceConflict { .. }) => {
                return None
            }
            // On a slow disk, the others can keep the file locked for too long.
            Err(Error::Storage(error))
                if error.sqlite_error_code() == Some(rusqlite::ErrorCode::DatabaseBusy) => {}
            Err(error) => panic!("{error:?}"),
        }
    }
}

#[test]
fn threads_that_share_accounts_lose_no_money() {
    let (_dir, path, mut j) = journal();
    let accounts: Vec<_> = (0..3).map(stream).collect();
    start(&mut j, &accounts, 1);
    let conflicts: u32 = std::thread::scope(|scope| {
        let runs: Vec<_> = (0..4)
            .map(|thread| {
                let (path, accounts) = (&path, &accounts);
                scope.spawn(move || {
                    let mut j = Journal::open(path).unwrap();
                    let mut random = Lcg(thread + 1);
                    let (mut done, mut conflicts) = (0, 0);
                    while done < 40 {
                        let mut which = random.some(3);
                        if which.len() == 1 {
                            which.push((which[0] + 1) % 3);
                        }
                        let amount = random.pick(60) as i64;
                        let name = format!("{thread}-{done}-{conflicts}");
                        match transfer(&mut j, accounts, 1, &which, amount, &name) {
                            Some(_) => done += 1,
                            None => conflicts += 1,
                        }
                    }
                    conflicts
                })
            })
            .collect();
        runs.into_iter().map(|r| r.join().unwrap()).sum()
    });
    let stored = check(&mut j, &accounts);
    assert!(conflicts > 0, "nobody was in the way of another");
    assert!(stored.len() > 40, "{}", stored.len());
}

const PATH: &str = "ATTO_SEVERAL_CRASH_PATH";
const EPOCH: &str = "ATTO_SEVERAL_CRASH_EPOCH";

/// Not a test by itself: the parent runs this binary again as the writer.
#[test]
fn transferring_process() {
    let Ok(path) = std::env::var(PATH) else {
        return;
    };
    let epoch: i64 = std::env::var(EPOCH).unwrap().parse().unwrap();
    let mut j = Journal::open(path).unwrap();
    let accounts: Vec<_> = (0..5).map(stream).collect();
    start(&mut j, &accounts, epoch);
    let mut random = Lcg(epoch as u64);
    for n in 0..u32::MAX {
        let mut which = random.some(5);
        if which.len() == 1 {
            which.push((which[0] + 1) % 5);
        }
        let amount = random.pick(40) as i64;
        let name = format!("{epoch}-{n}");
        let name = transfer(&mut j, &accounts, epoch, &which, amount, &name).unwrap();
        // One string, so that a kill cannot leave half a number that looks whole.
        let which: String = which.iter().map(|n| format!(" {n}")).collect();
        println!("ACK {name}{which} .");
    }
}

#[test]
fn a_killed_process_leaves_no_half_transfer() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("journal.db");
    let accounts: Vec<_> = (0..5).map(stream).collect();
    let mut random = Lcg(std::process::id() as u64);
    let mut acknowledged = Vec::new();
    let rounds = 20;
    for epoch in 1..=rounds {
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["transferring_process", "--exact", "--nocapture"])
            .env(PATH, &path)
            .env(EPOCH, epoch.to_string())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        let mut note = |line: String| {
            let Some(rest) = line.split_once("ACK ").and_then(|l| l.1.strip_suffix(" .")) else {
                return 0;
            };
            let mut words = rest.split(' ');
            let name = words.next().unwrap().to_string();
            let which: Vec<usize> = words.map(|n| n.parse().unwrap()).collect();
            acknowledged.push((name, which));
            1
        };
        let (mut seen, wanted) = (0, 1 + random.pick(12));
        while seen < wanted {
            seen += note(lines.next().unwrap().unwrap());
        }
        std::thread::sleep(std::time::Duration::from_micros(random.pick(3000)));
        child.kill().unwrap();
        assert!(!child.wait().unwrap().success());
        lines.map_while(|l| l.ok()).for_each(|line| {
            note(line);
        });
        check(&mut Journal::open(&path).unwrap(), &accounts);
    }
    let owner = rounds + 1;
    let mut j = Journal::open(&path).unwrap();
    for s in &accounts {
        j.fence(s, owner).unwrap();
    }
    let stored = check(&mut j, &accounts);
    let mut moved = 0;
    for (name, which) in &acknowledged {
        let owners: Vec<_> = which.iter().map(|n| (&accounts[*n], owner)).collect();
        let found = j.resolve_all(name, name.as_bytes(), &owners).unwrap();
        let receipts = found.unwrap_or_else(|| panic!("{name} is lost"));
        // Without enough money it is stored as refused, everywhere.
        let changed = receipts[0].events == 1;
        assert!(
            receipts.iter().all(|r| (r.events == 1) == changed),
            "{name}"
        );
        assert_eq!(stored.contains(name), changed, "{name}");
        moved += usize::from(changed);
    }
    // A kill can hide at most one reply.
    assert!(stored.len() <= moved + rounds as usize);
    println!(
        "{rounds} kills, {} acknowledged transfers, {} stored without a reply, {} refused",
        acknowledged.len(),
        stored.len() - moved,
        acknowledged.len() - moved
    );
}
