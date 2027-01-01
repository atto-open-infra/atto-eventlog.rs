//! The whole history of a group in one file, and a new group that goes on from it.
//!
//! The file holds the ordered commands. Everything else follows from them, so
//! restoring runs them all again and compares the digest that the nodes agreed on.
//! That finds damage. It does not find a file that someone rewrote on purpose.
use crate::replica::{image, Replica};
use crate::*;
use std::io::{Read, Write};

const MAGIC: &[u8] = b"atto-eventlog backup 1\n";
const MAX_NAME: usize = 4096;
/// More than a command within the limits can have.
const MAX_COMMAND: usize = 2 * MAX_BATCH;
/// Log indexes between two restores. No group commits that many entries.
const SPAN: u32 = 44;
const MAX_NUMBER: u32 = 1 << 18;

/// The number of the restore that a group at this log index comes from, or 0.
pub fn number(index: u64) -> u32 {
    (index >> SPAN) as u32
}

/// What a backup contains.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Backup {
    pub group: String,
    /// The last log index in it. Nothing after that will be there.
    pub index: u64,
    /// Equal on every node that is at this index.
    pub digest: [u8; 32],
}

/// Where a restored group goes on.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Restored {
    pub backup: Backup,
    /// The new log index. It is also a good first term for the consensus log.
    pub index: u64,
    /// See `Replica::image`.
    pub image: Vec<u8>,
}

/// Copy the history of a replica's file. Its node may be running and go on
/// writing. What it commits in the meantime is not in the copy.
///
/// The caller must make the file durable. After an error it is not a backup.
pub fn save(journal: &Path, out: &mut impl Write) -> Result<Backup> {
    let db = Connection::open_with_flags(journal, rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    db.busy_timeout(Duration::from_secs(5))?;
    db.execute_batch("PRAGMA query_only=ON")?;
    let version: i64 = db.query_row("PRAGMA user_version", [], |r| r.get(0))?;
    if version != replica::FORMAT {
        return Err(Error::Format);
    }
    let backup = db.query_row("SELECT name,applied,digest FROM replica", [], |r| {
        Ok(Backup {
            group: r.get(0)?,
            index: r.get(1)?,
            digest: r.get(2)?,
        })
    })?;
    out.write_all(MAGIC)?;
    put(out, backup.group.as_bytes())?;
    out.write_all(&backup.index.to_be_bytes())?;
    out.write_all(&backup.digest)?;
    out.write_all(&chain::backup(&backup.group, backup.index, &backup.digest))?;
    // One short read after another. A long one would keep the node from
    // shortening its log.
    let mut select = db.prepare(
        "SELECT idx,command FROM commits WHERE idx>?1 AND idx<=?2 ORDER BY idx LIMIT 256",
    )?;
    let (mut last, mut digest) = (0, chain::group(&backup.group));
    loop {
        let before = last;
        let mut rows = select.query([last, backup.index])?;
        while let Some(row) = rows.next()? {
            let command: Vec<u8> = row.get(1)?;
            last = row.get(0)?;
            digest = chain::commit(&digest, last, &command);
            out.write_all(&last.to_be_bytes())?;
            put(out, &command)?;
        }
        if last == before {
            break;
        }
    }
    match digest == backup.digest {
        true => Ok(backup),
        false => Err(Error::HistoryMismatch),
    }
}

/// Create a replica's file from a backup, for a new group of nodes 1 to 5.
///
/// The old group may have done more than the backup knows, and its owners may
/// still be there. So the new one goes on at a much higher log index, and begins
/// by taking every stream from its owner. No epoch of the old group is valid in
/// it, and none is ever issued again.
///
/// `number` is 1 for the first restore of a group, and higher than any before
/// for the next, also if that one was given up. It must be the same for all nodes.
/// After an error, delete `journal`.
pub fn restore(
    input: &mut impl Read,
    journal: &Path,
    group: &str,
    number: u32,
) -> Result<Restored> {
    let bad = Error::Backup;
    if input_bytes(input, MAGIC.len())? != MAGIC {
        return Err(bad("this is not a backup"));
    }
    let name = item(input, MAX_NAME)?;
    let index = u64::from_be_bytes(array(input)?);
    let digest = array(input)?;
    if name != group.as_bytes() {
        return Err(bad("it is from a group with another name"));
    }
    // Empty entries at the end leave no trace in the digest.
    if array(input)? != chain::backup(group, index, &digest) {
        return Err(bad("it is damaged"));
    }
    if number > MAX_NUMBER || number <= self::number(index) {
        return Err(bad(
            "the number must be higher than that of every earlier restore",
        ));
    }
    if journal.exists() {
        return Err(bad("there is a journal already"));
    }
    let mut replica = Replica::open(journal, group)?;
    let mut failure = None;
    let copied = replica.catch_up(&image(index, &digest), |_, _| {
        page(input).map_err(|error| {
            failure = Some(error);
            Error::HistoryMismatch
        })
    });
    copied.map_err(|error| failure.unwrap_or(error))?;
    // It did not have to read anything of a backup without entries.
    if !page(input)?.is_empty() {
        return Err(bad("there is something after its end"));
    }
    let next = u64::from(number) << SPAN;
    replica.begin_again(next)?;
    Ok(Restored {
        backup: Backup {
            group: group.into(),
            index,
            digest,
        },
        index: next,
        image: replica.image(),
    })
}

/// Empty at the end of the file.
fn page(input: &mut impl Read) -> Result<Vec<(u64, Vec<u8>)>> {
    let mut page = vec![];
    while page.len() < 256 {
        let mut index = [0; 8];
        if input.read(&mut index[..1])? == 0 {
            break;
        }
        input.read_exact(&mut index[1..]).map_err(cut)?;
        page.push((u64::from_be_bytes(index), item(input, MAX_COMMAND)?));
    }
    Ok(page)
}

fn cut(error: std::io::Error) -> Error {
    match error.kind() {
        std::io::ErrorKind::UnexpectedEof => Error::Backup("it is not complete"),
        _ => Error::File(error),
    }
}

fn array<const N: usize>(input: &mut impl Read) -> Result<[u8; N]> {
    let mut bytes = [0; N];
    input.read_exact(&mut bytes).map_err(cut)?;
    Ok(bytes)
}

fn input_bytes(input: &mut impl Read, length: usize) -> Result<Vec<u8>> {
    let mut bytes = vec![0; length];
    input.read_exact(&mut bytes).map_err(cut)?;
    Ok(bytes)
}

fn item(input: &mut impl Read, max: usize) -> Result<Vec<u8>> {
    let length = u32::from_be_bytes(array(input)?) as usize;
    match length <= max {
        true => input_bytes(input, length),
        false => Err(Error::Backup("it is damaged")),
    }
}

fn put(out: &mut impl Write, bytes: &[u8]) -> Result<()> {
    out.write_all(&(bytes.len() as u32).to_be_bytes())?;
    Ok(out.write_all(bytes)?)
}
