//! The latest state of each stream, as its owner saved it, so that a new owner
//! can read fewer events. It never replaces events: without a usable snapshot
//! the owner reads all of them.
use crate::*;

/// A state that is the result of all events up to `sequence`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Snapshot {
    pub sequence: i64,
    /// Epoch of the owner that saved it.
    pub epoch: i64,
    /// Version of the state's form. A reader that does not know it must
    /// ignore the snapshot and read all events.
    pub schema: u32,
    pub state: Vec<u8>,
}

impl Journal {
    /// Keep a snapshot in place of the last one. It must describe the stream's
    /// head, so that `SequenceConflict` tells an owner that missed something.
    /// It adds no event and does not move the head.
    pub fn save_snapshot(&mut self, stream: &StreamId, snapshot: &Snapshot) -> Result<()> {
        check(snapshot)?;
        let tx = self.write()?;
        save(&tx, &stream.encode(), snapshot)?;
        tx.commit().map_err(Error::OutcomeUnknown)
    }

    /// The last snapshot, or `None` if there is none or it does not belong to
    /// the event it names. Continue with `read(stream, sequence, ..)`. That
    /// checks the later events, but not the earlier ones.
    pub fn snapshot(&mut self, stream: &StreamId) -> Result<Option<Snapshot>> {
        let id = stream.encode();
        let tx = self.db.transaction()?;
        let found: Option<(Snapshot, [u8; 32])> = tx
            .query_row(
                "SELECT sequence,epoch,schema,state,digest FROM snapshots WHERE stream=?1",
                [&id],
                |r| {
                    let snapshot = Snapshot {
                        sequence: r.get(0)?,
                        epoch: r.get(1)?,
                        schema: r.get(2)?,
                        state: r.get(3)?,
                    };
                    Ok((snapshot, r.get(4)?))
                },
            )
            .optional()?;
        let Some((snapshot, digest)) = found else {
            return Ok(None);
        };
        // The event's digest covers the stream and every event before it.
        let event: Option<[u8; 32]> = tx
            .query_row(
                "SELECT digest FROM events WHERE stream=?1 AND sequence=?2",
                params![id, snapshot.sequence],
                |r| r.get(0),
            )
            .optional()?;
        let fits = event.is_some_and(|event| chain::snapshot(&event, &snapshot) == digest);
        Ok(fits.then_some(snapshot))
    }
}

pub(crate) fn check(snapshot: &Snapshot) -> Result<()> {
    match snapshot.sequence >= 1 && snapshot.state.len() <= MAX_ITEM {
        true => Ok(()),
        false => Err(Error::Limit),
    }
}

pub(crate) fn save(tx: &Transaction<'_>, id: &[u8], snapshot: &Snapshot) -> Result<()> {
    let current = owned(tx, id, snapshot.epoch)?;
    if current.head != snapshot.sequence {
        return Err(Error::SequenceConflict { head: current.head });
    }
    tx.execute(
        "INSERT OR REPLACE INTO snapshots VALUES(?1,?2,?3,?4,?5,?6)",
        params![
            id,
            snapshot.sequence,
            snapshot.epoch,
            snapshot.schema,
            snapshot.state,
            chain::snapshot(&current.digest, snapshot)
        ],
    )?;
    Ok(())
}

/// Also added to files from before there were snapshots.
pub(crate) const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS snapshots(
  stream BLOB PRIMARY KEY REFERENCES streams(id), sequence INTEGER NOT NULL,
  epoch INTEGER NOT NULL, schema INTEGER NOT NULL, state BLOB NOT NULL, digest BLOB NOT NULL
) WITHOUT ROWID;
";
