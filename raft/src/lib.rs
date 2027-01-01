//! One replica of an event journal, kept in step with the others by Raft.
//!
//! The caller owns the clock, the threads and the authenticated transport:
//! call `tick` on a timer, `step` for each message, then `flush`, `apply`,
//! `compact` and `steer` in that order. After any error, drop the node and open it again.
use atto_consensus::Voter;
use atto_eventlog::backup::{self, Restored};
use atto_eventlog::{check_image, Outcome, Replica};
use std::io::Read;
use std::path::Path;

pub use atto_consensus::{Members, Message};

/// Bytes in one command, as the consensus library limits it.
pub const MAX_COMMAND: usize = 4096;
/// Log entries that a leader keeps on top of `keep` while a node that answers is
/// behind. They are in memory too: at most 64 MiB.
const HOLD: u64 = 16_384;
const RAFT: &str = "raft.db";
/// In a restored group, each message ends with this and the number of the restore.
const MARK: &[u8] = b"atto-restore";
/// The history of a node, which `atto_eventlog::backup::save` can copy.
pub const JOURNAL: &str = "journal.db";

#[derive(Debug)]
pub enum Error {
    Consensus(String),
    Journal(atto_eventlog::Error),
    /// The journal file is older than the Raft file next to it.
    JournalBehindRaft,
    /// The sender comes from another restore of this group than this node, or from
    /// before it. The message was ignored.
    OtherRestore {
        theirs: u32,
        ours: u32,
    },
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
    /// The restore that the group comes from, as far as an empty node has heard.
    heard: u32,
    broken: bool,
}

/// Create both files of node `id` from a backup, in a directory without them.
/// See `atto_eventlog::backup::restore` for `number`.
///
/// Do this for all of nodes 1 to 5, with the same backup and number, before any
/// of them starts. Compare `Restored`: it must be equal everywhere. A node that
/// starts with an empty directory instead would vote as if nothing had happened.
pub fn restore(
    id: u64,
    dir: &Path,
    group: &str,
    number: u32,
    backup: &mut impl Read,
) -> Result<Restored> {
    let journal = |error: std::io::Error| Error::Journal(error.into());
    if [RAFT, JOURNAL].iter().any(|file| dir.join(file).exists()) {
        let why = "this node has files already";
        return Err(Error::Journal(atto_eventlog::Error::Backup(why)));
    }
    // What an interrupted restore left here was never used.
    let part = dir.join("restore.part");
    if part.exists() {
        std::fs::remove_dir_all(&part).map_err(journal)?;
    }
    std::fs::create_dir(&part).map_err(journal)?;
    let restored = backup::restore(backup, &part.join(JOURNAL), group, number)?;
    let (at, image) = (restored.index, restored.image.clone());
    // No group holds that many elections, so no old node can have this term.
    Voter::begin(id, &part.join(RAFT), check_image, at, at, image)?;
    let sync = |dir: &Path| std::fs::File::open(dir)?.sync_all();
    sync(&part).map_err(journal)?;
    // In this order, a crash in between leaves a node that refuses to start.
    for file in [RAFT, JOURNAL] {
        std::fs::rename(part.join(file), dir.join(file)).map_err(journal)?;
        sync(dir).map_err(journal)?;
    }
    // Fails if SQLite left a part of them behind.
    std::fs::remove_dir(&part).map_err(journal)?;
    Ok(restored)
}

impl Node {
    /// `dir` holds this voter's two files. Every group starts with voters 1 to
    /// 5. A later one has no say until `change_members` has added it.
    pub fn open(id: u64, dir: &Path, group: &str) -> Result<Self> {
        let voter = Voter::open_members(id, &dir.join(RAFT), Some(check_image))?;
        let mut replica = Replica::open(dir.join(JOURNAL), group)?;
        let (delivered, image) = voter.checkpoint_data()?;
        if delivered > 0 && !replica.covers(&image)? {
            return Err(Error::JournalBehindRaft);
        }
        Ok(Self {
            voter,
            replica,
            delivered,
            heard: 0,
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

    /// Who is in the group now. `Replica::members` says who should be.
    pub fn members(&self) -> Members {
        self.voter.members()
    }

    /// If this node leads, take the next step toward the group that the journal
    /// asks for. Call it once per tick and after `compact`, which needs everything
    /// flushed: a step is a new proposal. True means that the change is complete.
    /// Do not stop a removed node before that.
    pub fn steer(&mut self) -> Result<bool> {
        self.usable()?;
        if !self.voter.leader() {
            return Ok(false);
        }
        let wanted = self.replica.members()?.wanted;
        Ok(self.voter.steer(&wanted)?)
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

    /// The number of the restore that this node's history comes from, or 0.
    fn restore(&self) -> u32 {
        match self.replica.applied() {
            0 => self.heard,
            index => backup::number(index),
        }
    }

    /// Take one message from an authenticated peer.
    ///
    /// Nodes from before a restore can come back. If they shared terms and votes with
    /// the new group, enough of them could elect one of their own.
    pub fn step(&mut self, from: u64, mut message: Message) -> Result<Step> {
        self.usable()?;
        let (theirs, ours) = (unmark(&mut message), self.restore());
        if theirs != ours {
            // One that joins now knows nothing yet.
            let empty = self.replica.applied() == 0 && self.voter.last_index() == 0;
            if !empty || theirs < ours {
                return Err(Error::OtherRestore { theirs, ours });
            }
            self.heard = theirs;
        }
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
        let number = self.restore();
        self.guarded(|node| {
            let mut messages = node.voter.flush()?;
            // Without a restore they stay as older versions know them.
            if number > 0 {
                messages.iter_mut().for_each(|one| mark(one, number));
            }
            Ok(messages)
        })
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
    ///
    /// A replica copies them up to here, and needs the log for what follows. So
    /// a leader waits with this while one is catching up, for `HOLD` entries more.
    pub fn compact(&mut self, keep: u64) -> Result<bool> {
        self.guarded(|node| {
            let applied = node.replica.applied();
            // After catching up, the journal can be ahead of this node's log.
            // A new member cannot use a checkpoint that is older than itself.
            let keep = if node.voter.checkpoint_outdated() {
                1
            } else if node.voter.catching_up() {
                keep.saturating_add(HOLD)
            } else {
                keep.max(1)
            };
            if node.delivered != applied || applied < node.compacted() + keep {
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

    /// Compress some old commands in the journal, see `Replica::pack`. True means that
    /// there may be more. It needs no order with the other calls.
    pub fn pack(&mut self, keep: u64, count: u32) -> Result<bool> {
        self.guarded(|node| Ok(node.replica.pack(keep, count)?))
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

/// Raft uses the context of some messages itself, so this goes after it.
fn mark(message: &mut Message, number: u32) {
    let context = [&message.context[..], MARK, &number.to_be_bytes()].concat();
    message.context = context.into();
}

/// Take the mark off again. 0 if there is none.
fn unmark(message: &mut Message) -> u32 {
    let Some((rest, number)) = message.context.split_last_chunk::<4>() else {
        return 0;
    };
    let Some(rest) = rest.strip_suffix(MARK) else {
        return 0;
    };
    let number = u32::from_be_bytes(*number);
    message.context = rest.to_vec().into();
    number
}
