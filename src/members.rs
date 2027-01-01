//! Which nodes the group wants to have, in the replicated history. Whoever
//! leads the consensus group brings its voters in line with this.
//!
//! Every group starts with nodes 1 to 5, whose addresses are in their
//! configuration files. Only later nodes are described here.
use crate::*;
use std::collections::{BTreeMap, BTreeSet};

/// The smallest and largest group.
pub const NODES: std::ops::RangeInclusive<usize> = 3..=7;
const FIRST: std::ops::RangeInclusive<i64> = 1..=5;
/// So that a change fits into one command.
const MAX_ADDRESS: usize = 256;
const MAX_CERTIFICATE: usize = 3072;

/// A node that joined after the group was created.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Peer {
    pub id: u64,
    /// Where it listens for the other nodes.
    pub peers: String,
    /// Where it listens for clients.
    pub clients: String,
    /// Its certificate, as DER.
    pub cert: Vec<u8>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Members {
    pub wanted: BTreeSet<u64>,
    /// Those of `wanted` that are not among the first five.
    pub added: BTreeMap<u64, Peer>,
    /// IDs that the group will never have again.
    pub gone: BTreeSet<u64>,
}

pub(crate) fn check(add: Option<&Peer>, remove: Option<u64>) -> Result<()> {
    let id = |id: u64| (1..=i64::MAX as u64).contains(&id);
    let address = |text: &str| (1..=MAX_ADDRESS).contains(&text.len());
    let fine = add.is_none_or(|peer| {
        id(peer.id)
            && address(&peer.peers)
            && address(&peer.clients)
            && (1..=MAX_CERTIFICATE).contains(&peer.cert.len())
    });
    match fine && remove.is_none_or(id) && (add.is_some() || remove.is_some()) {
        true => Ok(()),
        false => Err(Error::Limit),
    }
}

/// Repeating a change that is already in place does nothing and succeeds.
pub(crate) fn change(db: &Connection, add: Option<Peer>, remove: Option<u64>) -> Result<()> {
    let now = read(db)?;
    let added = add.as_ref().is_none_or(|p| now.added.get(&p.id) == Some(p));
    if added && remove.is_none_or(|id| now.gone.contains(&id)) {
        return Ok(());
    }
    let used = now.wanted.last().max(now.gone.last()).copied();
    let mut wanted = now.wanted;
    // A higher ID than any before is certainly new. A node that comes back with
    // an old ID and an empty disk would break promises it no longer knows.
    if add.as_ref().is_some_and(|p| Some(p.id) <= used)
        || remove.is_some_and(|id| !wanted.remove(&id))
    {
        return Err(Error::Members);
    }
    wanted.extend(add.as_ref().map(|p| p.id));
    if !NODES.contains(&wanted.len()) {
        return Err(Error::Members);
    }
    if let Some(peer) = add {
        db.execute(
            "INSERT INTO members VALUES(?1,0,?2,?3,?4)",
            params![peer.id, peer.peers, peer.clients, peer.cert],
        )?;
    }
    if let Some(id) = remove {
        db.execute(
            "INSERT INTO members VALUES(?1,1,'','',X'')
             ON CONFLICT(id) DO UPDATE SET gone=1",
            [id],
        )?;
    }
    Ok(())
}

/// A restored group starts with nodes 1 to 5, and knows no others.
pub(crate) fn reset(db: &Connection) -> Result<()> {
    db.execute("DELETE FROM members", [])?;
    Ok(())
}

pub(crate) fn read(db: &Connection) -> Result<Members> {
    let mut members = Members {
        wanted: FIRST.map(|id| id as u64).collect(),
        ..Members::default()
    };
    let mut select = db.prepare_cached("SELECT id,gone,peers,clients,cert FROM members")?;
    let mut rows = select.query([])?;
    while let Some(row) = rows.next()? {
        let id = row.get(0)?;
        if row.get(1)? {
            members.wanted.remove(&id);
            members.gone.insert(id);
            continue;
        }
        members.wanted.insert(id);
        let peer = Peer {
            id,
            peers: row.get(2)?,
            clients: row.get(3)?,
            cert: row.get(4)?,
        };
        members.added.insert(id, peer);
    }
    Ok(members)
}

pub(crate) const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS members(
  id INTEGER PRIMARY KEY, gone INTEGER NOT NULL,
  peers TEXT NOT NULL, clients TEXT NOT NULL, cert BLOB NOT NULL);
";
