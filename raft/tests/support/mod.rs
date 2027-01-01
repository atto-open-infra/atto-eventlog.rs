//! Real nodes, five at first, with real files and a simulated network and clock.
#![allow(dead_code)]
pub mod power;
use atto_eventlog::{command, Append, Event, Key, Outcome, Peer, StreamId};
use atto_eventlog_raft::{Error, Message, Node, Step, Ticket};
use raft::prelude::MessageType;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::PathBuf;

pub fn stream(key: i64) -> StreamId {
    StreamId::new("tenant", "bank", "account", Key::Int(key)).unwrap()
}

/// One event whose payload, request and receipt are the operation ID.
pub fn add(stream: &StreamId, epoch: i64, expected: i64, operation: &str) -> Vec<u8> {
    let event = Event {
        kind: 1,
        schema: 1,
        payload: operation.as_bytes().to_vec(),
    };
    let append = Append {
        epoch,
        expected,
        operation,
        request: operation.as_bytes(),
        events: &[event],
        receipt: operation.as_bytes(),
        outbox: &[],
    };
    command::append(stream, &append).unwrap()
}

pub struct Cluster {
    pub root: tempfile::TempDir,
    /// The node with ID 1 comes first.
    pub nodes: Vec<Option<Node>>,
    pub queue: VecDeque<Message>,
    /// Nodes that cannot exchange messages with the others.
    pub cut: BTreeSet<u64>,
    /// Outcome at each index. Every node must report the same one.
    pub applied: BTreeMap<u64, (u64, String)>,
    pub installs: usize,
    /// Who sent a message to whom that came from another restore.
    pub refused: BTreeSet<(u64, u64)>,
    pub keep: u64,
    /// The node that copies history slowly, and what it copies now.
    pub slow: Option<(u64, Option<Message>)>,
}

impl Cluster {
    pub fn new(keep: u64) -> Self {
        power::install();
        let mut cluster = Self {
            root: tempfile::tempdir().unwrap(),
            nodes: vec![],
            queue: VecDeque::new(),
            cut: BTreeSet::new(),
            applied: BTreeMap::new(),
            installs: 0,
            refused: BTreeSet::new(),
            keep,
            slow: None,
        };
        for _ in 1..=5 {
            cluster.create();
        }
        cluster
    }

    /// Start one more node with an empty directory and return its ID.
    pub fn create(&mut self) -> u64 {
        self.nodes.push(None);
        let id = self.nodes.len() as u64;
        std::fs::create_dir(self.dir(id)).unwrap();
        self.start(id);
        id
    }

    pub fn ids(&self) -> std::ops::RangeInclusive<u64> {
        1..=self.nodes.len() as u64
    }

    /// The command that adds and removes these nodes.
    pub fn change(add: Option<u64>, remove: Option<u64>) -> Vec<u8> {
        let peer = add.map(|id| Peer {
            id,
            peers: format!("h{id}:1"),
            clients: format!("h{id}:2"),
            cert: vec![1],
        });
        command::change_members(peer.as_ref(), remove).unwrap()
    }

    /// Tick until the group is what the journal asks for, on all its nodes.
    pub fn complete(&mut self) {
        for _ in 0..400 {
            let leader = self.leader();
            let wanted = self.node(leader).replica().members().unwrap().wanted;
            let last = self.node(leader).replica().applied();
            let there = wanted.iter().all(|id| {
                self.nodes[*id as usize - 1].as_mut().is_some_and(|node| {
                    let members = node.members();
                    node.replica().applied() == last
                        && members.voters == wanted
                        && members.outgoing.is_empty()
                        && members.learners.is_empty()
                })
            });
            if there {
                return;
            }
            self.tick_all();
        }
        let members: Vec<_> = self.nodes.iter().flatten().map(Node::members).collect();
        panic!("the change does not complete: {members:?}");
    }

    pub fn dir(&self, id: u64) -> PathBuf {
        self.root.path().join(id.to_string())
    }

    pub fn open(&self, id: u64) -> atto_eventlog_raft::Result<Node> {
        Node::open(id, &self.dir(id), "accounts")
    }

    pub fn start(&mut self, id: u64) {
        self.nodes[id as usize - 1] = Some(self.open(id).unwrap());
    }

    /// Drop the node with everything it had only in memory.
    pub fn crash(&mut self, id: u64) {
        self.nodes[id as usize - 1] = None;
        let (gone, rest): (VecDeque<_>, _) = self.queue.drain(..).partition(|m| m.to == id);
        self.queue = rest;
        gone.iter().for_each(|m| self.lose(m));
    }

    /// The transport failed to deliver this message.
    pub fn lose(&mut self, m: &Message) {
        if self.up(m.from) {
            self.node(m.from).unreachable(m.to);
            if m.has_snapshot() {
                self.node(m.from).snapshot_sent(m.to, false);
            }
        }
    }

    /// The snapshot message that this leader would send.
    pub fn snapshot(&mut self, leader: u64, to: u64) -> Message {
        // Take the form of any message, so that the terms are right.
        self.node(leader).tick();
        let sent = self.node(leader).flush().unwrap();
        let mut message = sent.into_iter().find(|m| m.to == to).unwrap();
        let image = self.node(leader).replica().image();
        let index = self.node(leader).compacted();
        let term = self.applied[&index].0;
        message.set_msg_type(MessageType::MsgSnapshot);
        message.commit = 0;
        let snapshot = message.mut_snapshot();
        snapshot.data = image.into();
        let about = snapshot.mut_metadata();
        (about.index, about.term) = (index, term);
        about.mut_conf_state().voters = vec![1, 2, 3, 4, 5];
        message
    }

    /// Crash, and lose everything that was not synced.
    pub fn power_loss(&mut self, id: u64) {
        let dir = self.dir(id);
        let held = power::held(&dir);
        self.crash(id);
        power::lose(&dir, &held);
    }

    pub fn node(&mut self, id: u64) -> &mut Node {
        self.nodes[id as usize - 1].as_mut().expect("node is down")
    }

    pub fn up(&self, id: u64) -> bool {
        self.nodes[id as usize - 1].is_some()
    }

    pub fn work(&mut self, id: u64) {
        let keep = self.keep;
        let node = self.node(id);
        let messages = node.flush().unwrap();
        let applied = node.apply().unwrap();
        node.compact(keep).unwrap();
        // Smaller pieces than usual, so that there are many.
        node.pack(keep, 5).unwrap();
        node.steer().unwrap();
        self.queue.extend(messages);
        for one in applied {
            self.record(one.at, &one.outcome);
        }
    }

    pub fn record(&mut self, at: Ticket, outcome: &Outcome) {
        let new = (at.term, format!("{outcome:?}"));
        let first = self.applied.entry(at.index).or_insert_with(|| new.clone());
        assert_eq!(*first, new, "replicas disagree at {}", at.index);
    }

    pub fn reaches(&self, m: &Message) -> bool {
        self.up(m.to) && self.up(m.from) && self.cut.contains(&m.to) == self.cut.contains(&m.from)
    }

    pub fn deliver(&mut self, m: Message) {
        let (from, to, snapshot) = (m.from, m.to, m.has_snapshot());
        if !self.reaches(&m) {
            self.lose(&m);
            return;
        }
        let mut accepted = true;
        // Out of the array, so that the sender can be read at the same time.
        let mut node = self.nodes[to as usize - 1].take().unwrap();
        let step = match node.step(from, m) {
            Err(Error::OtherRestore { .. }) => {
                self.nodes[to as usize - 1] = Some(node);
                self.refused.insert((from, to));
                if snapshot {
                    self.node(from).snapshot_sent(to, false);
                }
                return;
            }
            step => step.unwrap(),
        };
        if let (Step::NeedsHistory(m), Some((id, copies))) = (&step, &mut self.slow) {
            if *id == to {
                copies.get_or_insert_with(|| m.clone());
                accepted = false;
            }
        }
        if let (Step::NeedsHistory(m), true) = (step, accepted) {
            let source = self.node(from).replica();
            accepted = node
                .install(from, m, |after, through| source.history(after, through))
                .is_ok();
            self.installs += accepted as usize;
        }
        self.nodes[to as usize - 1] = Some(node);
        if snapshot {
            self.node(from).snapshot_sent(to, accepted);
        }
        self.work(to);
    }

    /// The slow node has copied the history up to the snapshot it was offered.
    pub fn copied(&mut self) {
        let Some((id, Some(m))) = self.slow.as_mut().map(|(id, m)| (*id, m.take())) else {
            return;
        };
        let mut node = self.nodes[id as usize - 1].take().unwrap();
        let source = self.node(m.from).replica();
        let (from, history) = (m.from, |after, through| source.history(after, through));
        self.installs += node.install(from, m, history).is_ok() as usize;
        self.nodes[id as usize - 1] = Some(node);
        self.work(id);
        self.settle();
    }

    /// Deliver everything in order until nothing is left to send.
    pub fn settle(&mut self) {
        for id in self.ids() {
            if self.up(id) {
                self.work(id);
            }
        }
        for _ in 0..20_000 {
            let Some(m) = self.queue.pop_front() else {
                return;
            };
            self.deliver(m);
        }
        panic!("the network did not settle");
    }

    pub fn tick_all(&mut self) {
        for node in self.nodes.iter_mut().flatten() {
            node.tick();
        }
        self.settle();
    }

    /// The newest leader outside the cut, after waiting for an election.
    pub fn leader(&mut self) -> u64 {
        for _ in 0..200 {
            let found = self.ids().find(|id| {
                !self.cut.contains(id)
                    && self.nodes[*id as usize - 1]
                        .as_ref()
                        .is_some_and(Node::leader)
            });
            if let Some(id) = found {
                return id;
            }
            self.tick_all();
        }
        panic!("no leader");
    }

    /// Propose at the leader and return the committed outcome.
    pub fn commit(&mut self, command: Vec<u8>) -> String {
        for _ in 0..50 {
            let leader = self.leader();
            let Ok(ticket) = self.node(leader).propose(command.clone()) else {
                self.tick_all();
                continue;
            };
            self.settle();
            // It may need a few heartbeats. Proposed again too early, both count,
            // and the answer would be that of the second.
            for _ in 0..40 {
                match self.applied.get(&ticket.index) {
                    Some((term, outcome)) if *term == ticket.term => return outcome.clone(),
                    Some(_) => break,
                    None => self.tick_all(),
                }
            }
        }
        panic!("nothing commits");
    }

    /// Take the stream and return the new epoch.
    pub fn acquire(&mut self, stream: &StreamId) -> i64 {
        let leader = self.leader();
        let current = self.node(leader).replica().epoch(stream).unwrap();
        let outcome = self.commit(command::acquire(stream, current));
        assert!(outcome.starts_with("Acquired"), "{outcome}");
        let leader = self.leader();
        self.node(leader).replica().epoch(stream).unwrap()
    }

    pub fn payload_count(&mut self, id: u64, stream: &StreamId) -> usize {
        let replica = self.node(id).replica();
        let page = replica.read(stream, 0, 1000).unwrap();
        assert!(page.len() < 1000);
        page.len()
    }

    pub fn payloads(&mut self, id: u64, stream: &StreamId) -> Vec<(i64, String)> {
        let (mut out, mut after) = (vec![], 0);
        loop {
            let page = self.node(id).replica().read(stream, after, 100).unwrap();
            let Some(last) = page.last() else { return out };
            after = last.sequence;
            out.extend(
                page.into_iter()
                    .map(|r| (r.epoch, String::from_utf8(r.event.payload).unwrap())),
            );
        }
    }
}
