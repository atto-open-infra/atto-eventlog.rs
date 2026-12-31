//! One of five replicas of an event journal, kept in step by Raft.
//!
//! The caller owns the clock, the threads and the authenticated transport:
//! call `tick` on a timer, `step` for each message, then `flush`, `apply` and
//! `compact` in that order. After any error, drop the node and open it again.
use atto_consensus::Voter;
use atto_eventlog::{check_image, Outcome, Replica};
use std::path::Path;

pub use atto_consensus::Message;

/// Bytes in one command, as the consensus library limits it.
pub const MAX_COMMAND: usize = 4096;

#[derive(Debug)]
pub enum Error {
    Consensus(String),
    Journal(atto_eventlog::Error),
    /// The journal file is older than the Raft file next to it.
    JournalBehindRaft,
}

impl From<Box<dyn std::error::Error>> for Error {
    fn from(error: Box<dyn std::error::Error>) -> Self {
        Self::Consensus(error.to_string())
    }
}

impl From<atto_eventlog::Error> for Error {
    fn from(error: atto_eventlog::Error) -> Self {
        Self::Journal(error)
    }
}

pub type Result<T> = std::result::Result<T, Error>;

/// Where a proposal will be if it commits. It committed if an `Applied` has
/// both the same index and the same term. The same index with another term
/// means a different command took its place.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Ticket {
    pub index: u64,
    pub term: u64,
}

/// One committed command, as every replica executes it.
#[derive(Debug)]
pub struct Applied {
    pub at: Ticket,
    pub outcome: Outcome,
}

#[must_use]
#[derive(Debug)]
pub enum Step {
    Done,
    /// The leader has dropped log entries this node still needs. Fetch its
    /// history and call `install` with this message.
    NeedsHistory(Message),
}

pub struct Node {
    voter: Voter,
    replica: Replica,
    /// Last index this node's own log delivered as committed.
    delivered: u64,
    broken: bool,
}

impl Node {
    /// `dir` holds this voter's two files. Voter IDs are 1 to 5.
    pub fn open(id: u64, dir: &Path, group: &str) -> Result<Self> {
        let voter = Voter::open_with(id, &dir.join("raft.db"), Some(check_image))?;
        let mut replica = Replica::open(dir.join("journal.db"), group)?;
        let (delivered, image) = voter.checkpoint_data()?;
        if delivered > 0 && !replica.covers(&image)? {
            return Err(Error::JournalBehindRaft);
        }
        Ok(Self {
            voter,
            replica,
            delivered,
            broken: false,
        })
    }

    pub fn tick(&mut self) {
        self.voter.tick();
    }

    pub fn campaign(&mut self) -> Result<()> {
        Ok(self.voter.campaign()?)
    }

    pub fn leader(&self) -> bool {
        !self.broken && self.voter.leader()
    }

    pub fn term(&self) -> u64 {
        self.voter.term()
    }

    pub fn unreachable(&mut self, peer: u64) {
        self.voter.unreachable(peer);
    }

    /// Report whether a snapshot message reached its peer. The transport must do
    /// this for every one, including those it drops. Raft sends that peer nothing
    /// more until it hears, so a forgotten report leaves the peer behind for good.
    pub fn snapshot_sent(&mut self, peer: u64, delivered: bool) {
        self.voter.report_transfer(peer, delivered);
    }

    pub fn replica(&mut self) -> &mut Replica {
        &mut self.replica
    }

    /// Start of the log this node still holds.
    pub fn compacted(&self) -> u64 {
        self.voter.checkpoint_index()
    }

    /// Offer a command from `atto_eventlog::command` to the group. An error
    /// means it was not proposed. Success does not mean it will commit.
    pub fn propose(&mut self, command: Vec<u8>) -> Result<Ticket> {
        self.usable()?;
        self.voter.propose(command)?;
        Ok(Ticket {
            index: self.voter.last_index(),
            term: self.voter.term(),
        })
    }

    /// Take one message from an authenticated peer.
    pub fn step(&mut self, from: u64, message: Message) -> Result<Step> {
        self.usable()?;
        // Raft counts a voter that accepts a snapshot as holding everything
        // before it. The snapshot has only a digest, so get the history first.
        if message.has_snapshot() && !self.replica.covers(&message.get_snapshot().data)? {
            return Ok(Step::NeedsHistory(message));
        }
        self.voter.step(from, message)?;
        Ok(Step::Done)
    }

    /// Store the missing history, then let Raft accept the snapshot.
    /// `next(after, through)` returns pages of the sender's `Replica::history`.
    /// If it fails, nothing changed and the node remains usable. Raft will
    /// send the snapshot again.
    pub fn install(
        &mut self,
        from: u64,
        message: Message,
        next: impl FnMut(u64, u64) -> atto_eventlog::Result<Vec<(u64, Vec<u8>)>>,
    ) -> Result<()> {
        self.usable()?;
        self.replica.catch_up(&message.get_snapshot().data, next)?;
        self.voter.step(from, message)?;
        Ok(())
    }

    /// Store new log entries and votes, then return the messages to send.
    pub fn flush(&mut self) -> Result<Vec<Message>> {
        self.guarded(|node| Ok(node.voter.flush()?))
    }

    /// Execute newly committed commands. Reply to callers only from here.
    pub fn apply(&mut self) -> Result<Vec<Applied>> {
        self.guarded(|node| {
            let mut all = vec![];
            loop {
                let entries = node.voter.committed(node.replica.applied())?;
                let Some(&(last, _)) = entries.last() else {
                    return Ok(all);
                };
                let mut places = vec![];
                for (index, command) in &entries {
                    if !command.is_empty() {
                        let term = node.voter.entry_term(*index)?;
                        places.push(Ticket {
                            index: *index,
                            term,
                        });
                    }
                }
                let outcomes = node.replica.apply(&entries)?;
                node.delivered = last;
                let applied = places.into_iter().zip(outcomes);
                all.extend(applied.map(|(at, outcome)| Applied { at, outcome }));
            }
        })
    }

    /// Drop log entries whose effects are stored, once there are `keep` of
    /// them. Call it right after `flush` and `apply`. Their commands stay in
    /// the journal for replicas that are behind.
    pub fn compact(&mut self, keep: u64) -> Result<bool> {
        self.guarded(|node| {
            let applied = node.replica.applied();
            // After catching up, the journal can be ahead of this node's log.
            if node.delivered != applied || applied < node.compacted() + keep.max(1) {
                return Ok(false);
            }
            // Raft's log is the only durable copy of what came after the last sync.
            if !node.replica.sync()? {
                return Ok(false);
            }
            node.voter.checkpoint(applied, node.replica.image())?;
            Ok(true)
        })
    }

    fn usable(&self) -> Result<()> {
        match self.broken {
            true => Err(Error::Consensus("node must be opened again".into())),
            false => Ok(()),
        }
    }

    fn guarded<T>(&mut self, work: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
        self.usable()?;
        self.broken = true;
        let result = work(self)?;
        self.broken = false;
        Ok(result)
    }
}
