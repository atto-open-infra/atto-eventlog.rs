//! One failure at a time.
mod support;
use atto_eventlog::{command, Error as JournalError};
use atto_eventlog_raft::{Error, Step, MAX_COMMAND};
use support::{add, stream, Cluster};

fn names(range: std::ops::RangeInclusive<i64>) -> Vec<String> {
    range.map(|n| format!("op{n}")).collect()
}

/// Commit op1.. on nodes 1 to 3 while 4 and 5 are away, and compact the log.
fn two_nodes_behind() -> (Cluster, i64) {
    let mut c = Cluster::new(8);
    c.node(1).campaign().unwrap();
    c.settle();
    c.cut = [4, 5].into();
    // Until the leader notices, it keeps its log for them.
    for _ in 0..50 {
        c.tick_all();
    }
    let s = stream(1);
    let epoch = c.acquire(&s);
    for n in 1..=30 {
        let done = c.commit(add(&s, epoch, n - 1, &format!("op{n}")));
        assert!(done.contains("Committed"), "{done}");
    }
    let leader = c.leader();
    assert!(c.node(leader).compacted() > 20);
    (c, epoch)
}

#[test]
fn history_survives_losing_the_two_nodes_that_first_had_it() {
    let (mut c, _) = two_nodes_behind();
    c.cut.clear();
    for _ in 0..30 {
        c.tick_all();
    }
    assert!(c.installs >= 2, "{}", c.installs);
    c.crash(1);
    c.crash(2);
    let s = stream(1);
    let epoch = c.acquire(&s);
    let done = c.commit(add(&s, epoch, 30, "op31"));
    assert!(done.contains("Committed"), "{done}");
    c.tick_all();
    for id in [3, 4, 5] {
        let found: Vec<_> = c.payloads(id, &s).into_iter().map(|(_, p)| p).collect();
        assert_eq!(found, names(1..=31), "node {id}");
    }
}

#[test]
fn a_node_catches_up_while_the_others_write_faster_than_it_copies() {
    let (mut c, epoch) = two_nodes_behind();
    c.slow = Some((5, None));
    c.cut.clear();
    let s = stream(1);
    let mut head = 30;
    for _ in 0..10 {
        // More than the log holds, while it copies what it was offered before.
        for _ in 0..20 {
            head += 1;
            let done = c.commit(add(&s, epoch, head - 1, &format!("op{head}")));
            assert!(done.contains("Committed"), "{done}");
            c.tick_all();
        }
        c.copied();
    }
    c.tick_all();
    let leader = c.leader();
    let last = c.node(leader).replica().applied();
    assert_eq!(c.node(5).replica().applied(), last);
    // And the log does not stay long once everyone has it.
    c.commit(add(&s, epoch, head, "end"));
    c.tick_all();
    assert!(c.node(leader).compacted() > last - 20);
}

#[test]
fn raft_never_counts_a_node_without_the_history() {
    let (mut c, _) = two_nodes_behind();
    c.cut.clear();
    c.crash(4);
    let leader = c.leader();
    let snapshot = loop {
        for node in c.nodes.iter_mut().flatten() {
            node.tick();
        }
        for id in [1, 2, 3, 5] {
            c.work(id);
        }
        match c.queue.pop_front() {
            Some(m) if m.has_snapshot() && m.to == 5 => break m,
            Some(m) => c.deliver(m),
            None => {}
        }
    };
    let before = c.node(5).replica().image();
    let mut source = c.nodes[leader as usize - 1].take().unwrap();
    let node = c.node(5);
    let Step::NeedsHistory(message) = node.step(leader, snapshot).unwrap() else {
        panic!("accepted a snapshot without its history")
    };
    // The transfer fails, stops early, or arrives damaged.
    let gone = |_, _| Err(JournalError::Gap { applied: 0 });
    assert!(node.install(leader, message.clone(), gone).is_err());
    assert!(node
        .install(leader, message.clone(), |_, _| Ok(vec![]))
        .is_err());
    let damaged = node.install(leader, message.clone(), |after, through| {
        let mut page = source.replica().history(after, through)?;
        if let Some((_, command)) = page.last_mut() {
            *command.last_mut().unwrap() ^= 1;
        }
        Ok(page)
    });
    assert!(damaged.is_err());
    node.flush().unwrap();
    assert_eq!(node.compacted(), 0);
    assert_eq!(node.replica().image(), before);
    // Genuine history with a false index: Raft still refuses the snapshot.
    let mut forged = message.clone();
    forged.mut_snapshot().mut_metadata().index += 1;
    let refused = node.install(leader, forged, |a, t| source.replica().history(a, t));
    assert!(refused.is_err());
    node.flush().unwrap();
    assert_eq!(node.compacted(), 0);
    // The same message works once the real history arrives.
    node.install(leader, message, |a, t| source.replica().history(a, t))
        .unwrap();
    node.flush().unwrap();
    assert_eq!(node.compacted(), node.replica().applied());
}

#[test]
fn a_crash_between_history_and_snapshot_is_repaired() {
    let (mut c, _) = two_nodes_behind();
    c.crash(4);
    let leader = c.leader();
    let mut source = c.nodes[leader as usize - 1].take().unwrap();
    let (image, through) = (source.replica().image(), source.replica().applied());
    c.node(5)
        .replica()
        .catch_up(&image, |after, to| source.replica().history(after, to))
        .unwrap();
    c.nodes[leader as usize - 1] = Some(source);
    // Raft on node 5 has not heard of any of this.
    c.crash(5);
    c.start(5);
    assert_eq!(
        (c.node(5).compacted(), c.node(5).replica().applied()),
        (0, through)
    );
    assert!(!c.node(5).compact(1).unwrap());
    c.cut.clear();
    for _ in 0..30 {
        c.tick_all();
    }
    let s = stream(1);
    let epoch = c.acquire(&s);
    c.commit(add(&s, epoch, 30, "op31"));
    c.tick_all();
    assert_eq!(c.payloads(5, &s).len(), 31);
    assert!(c.node(5).compacted() > 0);
}

#[test]
fn a_leader_without_a_majority_commits_nothing() {
    let mut c = Cluster::new(1000);
    c.node(1).campaign().unwrap();
    c.settle();
    let s = stream(1);
    let old = c.acquire(&s);
    c.commit(add(&s, old, 0, "op1"));
    c.cut = [1, 2].into();
    let lost = c.node(1).propose(add(&s, old, 1, "lost")).unwrap();
    c.settle();
    assert!(!c.applied.contains_key(&lost.index));
    // The other side elects a leader, and a new owner continues.
    let new = c.acquire(&s);
    assert!(new > old);
    let done = c.commit(add(&s, new, 1, "op2"));
    assert!(done.contains("Committed"), "{done}");
    c.cut.clear();
    for _ in 0..30 {
        c.tick_all();
    }
    // Something else, perhaps an empty entry, has that place now.
    let there = c.applied.get(&lost.index);
    assert!(there.is_none_or(|(term, _)| *term != lost.term));
    // The old owner is refused, whichever node it asks.
    let late = c.commit(add(&s, old, 2, "late"));
    assert_eq!(late, format!("Refused(StaleEpoch {{ current: {new} }})"));
    for id in 1..=5 {
        let expected = [(old, "op1".to_string()), (new, "op2".to_string())];
        assert_eq!(c.payloads(id, &s), expected, "node {id}");
    }
}

#[test]
fn two_owners_never_get_the_same_epoch() {
    let mut c = Cluster::new(1000);
    let s = stream(1);
    let leader = c.leader();
    // Both saw a stream without an owner.
    let a = c.node(leader).propose(command::acquire(&s, 0)).unwrap();
    let b = c.node(leader).propose(command::acquire(&s, 0)).unwrap();
    c.settle();
    let first = a.index;
    assert_eq!(
        c.applied[&a.index].1,
        format!("Acquired {{ epoch: {first}, head: 0 }}")
    );
    assert_eq!(
        c.applied[&b.index].1,
        format!("Refused(StaleEpoch {{ current: {first} }})")
    );
}

#[test]
fn a_node_that_lost_its_journal_does_not_start() {
    let (mut c, _) = two_nodes_behind();
    let leader = c.leader();
    c.crash(leader);
    for file in ["journal.db", "journal.db-wal", "journal.db-shm"] {
        let _ = std::fs::remove_file(c.dir(leader).join(file));
    }
    assert!(matches!(c.open(leader), Err(Error::JournalBehindRaft)));
}

#[test]
fn an_unusable_proposal_leaves_the_node_working() {
    let mut c = Cluster::new(1000);
    let s = stream(1);
    let epoch = c.acquire(&s);
    let leader = c.leader();
    assert!(c.node(leader).propose(vec![0; MAX_COMMAND + 1]).is_err());
    let follower = leader % 5 + 1;
    assert!(c.node(follower).propose(command::acquire(&s, 0)).is_err());
    assert!(c.commit(add(&s, epoch, 0, "op1")).contains("Committed"));
}

#[test]
fn a_late_node_reports_the_term_an_entry_was_written_in() {
    let mut c = Cluster::new(1000);
    let s = stream(1);
    let epoch = c.acquire(&s);
    let first = c.leader();
    let late = first % 5 + 1;
    c.crash(late);
    c.commit(add(&s, epoch, 0, "op1"));
    c.crash(first);
    c.commit(add(&s, epoch, 1, "op2"));
    // `record` compares the terms with what the others reported.
    c.start(late);
    for _ in 0..30 {
        c.tick_all();
    }
    assert_eq!(c.payloads(late, &s).len(), 2);
}

#[test]
fn a_power_loss_everywhere_loses_nothing_that_was_acknowledged() {
    let mut c = Cluster::new(8);
    let s = stream(1);
    let epoch = c.acquire(&s);
    for n in 0..30 {
        assert!(c
            .commit(add(&s, epoch, n, &format!("op{n}")))
            .contains("Committed"));
        if n % 7 == 6 {
            (1..=5).for_each(|id| c.power_loss(id));
            (1..=5).for_each(|id| c.start(id));
        }
    }
    (0..30).for_each(|_| c.tick_all());
    for id in 1..=5 {
        assert_eq!(c.payload_count(id, &s), 30, "node {id}");
    }
}

/// Raft deletes its log when it installs a snapshot. A journal that was never
/// synced must not lose its only other copy that way.
#[test]
fn a_power_loss_after_a_snapshot_keeps_the_journal() {
    let mut c = Cluster::new(1000);
    let s = stream(1);
    let epoch = c.acquire(&s);
    for n in 0..5 {
        c.commit(add(&s, epoch, n, &format!("op{n}")));
    }
    c.tick_all();
    let leader = c.leader();
    let late = (1..=5).find(|id| *id != leader).unwrap();
    let applied = c.node(late).replica().applied();
    assert_eq!(applied, c.node(leader).replica().applied());
    assert!(c.node(leader).compact(1).unwrap());
    // A snapshot of exactly what the node already has.
    let snapshot = c.snapshot(leader, late);
    assert_eq!(snapshot.get_snapshot().get_metadata().index, applied);
    let step = c.node(late).step(leader, snapshot).unwrap();
    assert!(matches!(step, Step::Done));
    drop(c.node(late).flush().unwrap());
    c.power_loss(late);
    c.start(late);
    (0..30).for_each(|_| c.tick_all());
    assert_eq!(c.payload_count(late, &s), 5);
}

#[test]
fn a_lost_node_is_replaced_by_one_with_an_empty_disk() {
    let (mut c, epoch) = two_nodes_behind();
    c.cut.clear();
    c.crash(3);
    let s = stream(1);
    let new = c.create();
    let done = c.commit(Cluster::change(Some(new), Some(3)));
    assert_eq!(done, "MembersChanged");
    c.complete();
    let found: Vec<_> = c.payloads(new, &s).into_iter().map(|(_, p)| p).collect();
    assert_eq!(found, names(1..=30));
    // It counts: with two others gone, nothing commits without it.
    c.crash(4);
    c.crash(5);
    let done = c.commit(add(&s, epoch, 30, "op31"));
    assert!(done.contains("Committed"), "{done}");
    // The old one cannot come back, neither as it was nor with an empty disk.
    let back = c.commit(Cluster::change(Some(3), None));
    assert!(back.contains("Members"), "{back}");
}

#[test]
fn a_change_survives_a_power_loss_of_every_node_at_every_step() {
    let (mut c, _) = two_nodes_behind();
    c.cut.clear();
    for _ in 0..30 {
        c.tick_all();
    }
    let new = c.create();
    let leader = c.leader();
    let command = Cluster::change(Some(new), Some(leader));
    c.node(leader).propose(command).unwrap();
    let members = |c: &Cluster| -> Vec<_> {
        let nodes = c.nodes.iter().flatten();
        nodes.map(|node| node.members()).collect()
    };
    let mut stages = std::collections::BTreeMap::new();
    let mut before = members(&c);
    for _ in 0..1500 {
        if c.queue.is_empty() {
            c.nodes.iter_mut().flatten().for_each(|node| node.tick());
            c.ids().for_each(|id| c.work(id));
        }
        // One message at a time. The first three times that any node gets to a
        // stage, all lose their power. They may fall back a stage by that.
        if let Some(m) = c.queue.pop_front() {
            c.deliver(m);
        }
        let now = members(&c);
        let mut lose = false;
        for (now, before) in now.iter().zip(&before) {
            if now != before {
                let times = stages.entry(format!("{now:?}")).or_insert(0);
                *times += 1;
                lose |= *times <= 3;
            }
        }
        if lose {
            for id in c.ids() {
                c.power_loss(id);
                c.start(id);
            }
        }
        before = members(&c);
    }
    c.complete();
    assert_eq!(stages.len(), 3, "learning, joint, last: {stages:?}");
    let now = c.leader();
    let voters = c.node(now).members().voters;
    assert!(voters.contains(&new) && !voters.contains(&leader));
    let found: Vec<_> = c
        .payloads(new, &stream(1))
        .into_iter()
        .map(|(_, p)| p)
        .collect();
    assert_eq!(found, names(1..=30));
}

#[test]
fn a_complete_change_survives_a_power_loss_and_the_loss_of_two_nodes() {
    let (mut c, epoch) = two_nodes_behind();
    c.cut.clear();
    c.crash(3);
    let new = c.create();
    // Not `commit`, which may send it twice: a second command would sync.
    let leader = c.leader();
    let command = Cluster::change(Some(new), Some(3));
    c.node(leader).propose(command).unwrap();
    while !c.node(leader).steer().unwrap() || !c.node(leader).members().voters.contains(&new) {
        c.tick_all();
        assert_eq!(c.leader(), leader);
    }
    // Nothing was written since, so nothing else has synced what they know.
    for id in [1, 2, 4, 5, new] {
        c.power_loss(id);
    }
    for id in [4, 5, new] {
        c.start(id);
    }
    let s = stream(1);
    assert!(c.commit(add(&s, epoch, 30, "op31")).contains("Committed"));
}
