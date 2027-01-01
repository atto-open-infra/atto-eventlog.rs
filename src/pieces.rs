//! Old commands of a replica, compressed.
//!
//! An event is stored twice, as an event and in the command that added it. Almost
//! nobody reads an old command: only a replica that is far behind, and a backup. So
//! they are moved from `commits` to `pieces`, many in each row. Each replica does
//! that on its own, and what it gives to others stays the same.
use crate::replica::FORMAT;
use crate::*;

/// From here on a file has pieces. A program from before refuses it, because it
/// would take the missing commands for a damaged history.
pub(crate) const PACKED: i64 = FORMAT + 1;
/// A piece is closed at this many bytes, or after its first command.
const FULL: usize = 1024 * 1024;
const LEVEL: i32 = 3;

pub(crate) type Page = Vec<(u64, Vec<u8>)>;

struct Piece {
    first: u64,
    last: u64,
    /// The digest of the history up to `last`.
    digest: [u8; 32],
    /// Bytes before compression.
    size: usize,
    data: Vec<u8>,
}

/// Move the oldest `count` commands into a piece if `keep` others stay behind them.
/// False means there are not that many.
pub(crate) fn pack(tx: &Transaction<'_>, group: &str, keep: u64, count: u32) -> Result<bool> {
    let needed = keep.saturating_add(count.into()).min(i64::MAX as u64);
    let enough = tx
        .prepare_cached("SELECT 1 FROM commits ORDER BY idx LIMIT 1 OFFSET ?1")?
        .exists([needed.saturating_sub(1)])?;
    if count == 0 || !enough {
        return Ok(false);
    }
    let (mut page, mut size, mut expected) = (vec![], 0, [0; 32]);
    let mut select =
        tx.prepare_cached("SELECT idx,command,digest FROM commits ORDER BY idx LIMIT ?1")?;
    let mut rows = select.query([count])?;
    while let Some(row) = rows.next()? {
        let command: Vec<u8> = row.get(1)?;
        size += command.len();
        if size > FULL && !page.is_empty() {
            break;
        }
        page.push((row.get(0)?, command));
        expected = row.get(2)?;
    }
    drop(rows);
    let (first, last) = (page[0].0, page[page.len() - 1].0);
    let before = digest_before(tx, group, first)?;
    let raw = encode(&page);
    let data = zstd::bulk::compress(&raw, LEVEL)?;
    // The originals are deleted below. So look at what is really in the piece.
    let piece = Piece {
        first,
        last,
        digest: expected,
        size: raw.len(),
        data,
    };
    open(&piece, &before)?;
    if version(tx)? < PACKED {
        tx.execute_batch(SCHEMA)?;
        tx.pragma_update(None, "user_version", PACKED)?;
    }
    tx.prepare_cached("INSERT INTO pieces VALUES(?1,?2,?3,?4,?5)")?
        .execute(params![last, first, expected, piece.size, piece.data])?;
    tx.prepare_cached("DELETE FROM commits WHERE idx<=?1")?
        .execute([last])?;
    Ok(true)
}

/// Up to 256 commands after `after` and up to `through`. Empty if there are none.
/// It reads the file as of one moment, also while another connection packs it.
pub(crate) fn read(db: &Connection, group: &str, after: u64, through: u64) -> Result<Page> {
    let tx = db.unchecked_transaction()?;
    if let Some(piece) = find(&tx, "last>?1 ORDER BY last", after)? {
        let before = digest_before(&tx, group, piece.first)?;
        let mut page = open(&piece, &before)?;
        page.retain(|(index, _)| *index > after && *index <= through);
        return Ok(page);
    }
    let mut select = tx.prepare_cached(
        "SELECT idx,command FROM commits WHERE idx>?1 AND idx<=?2 ORDER BY idx LIMIT 256",
    )?;
    let rows = select.query_map([after, through], |r| Ok((r.get(0)?, r.get(1)?)))?;
    Ok(rows.collect::<std::result::Result<_, _>>()?)
}

/// The digest of the history up to `index`.
pub(crate) fn digest_at(db: &Connection, group: &str, index: u64) -> Result<[u8; 32]> {
    let recent = db
        .prepare_cached("SELECT digest FROM commits WHERE idx<=?1 ORDER BY idx DESC LIMIT 1")?
        .query_row([index], |r| r.get(0))
        .optional()?;
    if let Some(digest) = recent {
        return Ok(digest);
    }
    let Some(piece) = find(db, "first<=?1 ORDER BY last DESC", index)? else {
        return Ok(chain::group(group));
    };
    if piece.last <= index {
        return Ok(piece.digest);
    }
    let before = digest_before(db, group, piece.first)?;
    let page = open(&piece, &before)?;
    let until = page.iter().take_while(|(at, _)| *at <= index);
    Ok(until.fold(before, |digest, (at, command)| {
        chain::commit(&digest, *at, command)
    }))
}

fn digest_before(db: &Connection, group: &str, first: u64) -> Result<[u8; 32]> {
    if version(db)? < PACKED {
        return Ok(chain::group(group));
    }
    let found = db
        .prepare_cached("SELECT digest FROM pieces WHERE last<?1 ORDER BY last DESC LIMIT 1")?
        .query_row([first], |r| r.get(0))
        .optional()?;
    Ok(found.unwrap_or_else(|| chain::group(group)))
}

fn find(db: &Connection, which: &str, index: u64) -> Result<Option<Piece>> {
    if version(db)? < PACKED {
        return Ok(None);
    }
    let sql = format!("SELECT first,last,digest,size,data FROM pieces WHERE {which} LIMIT 1");
    let row = |r: &rusqlite::Row<'_>| {
        Ok(Piece {
            first: r.get(0)?,
            last: r.get(1)?,
            digest: r.get(2)?,
            size: r.get(3)?,
            data: r.get(4)?,
        })
    };
    Ok(db
        .prepare_cached(&sql)?
        .query_row([index], row)
        .optional()?)
}

fn version(db: &Connection) -> Result<i64> {
    Ok(db.query_row("PRAGMA user_version", [], |r| r.get(0))?)
}

/// The commands in a piece, if they are the ones that the digest is for.
fn open(piece: &Piece, before: &[u8; 32]) -> Result<Page> {
    let good = || {
        // A command can be longer than FULL, but not longer than this.
        if piece.size > FULL + 3 * MAX_BATCH {
            return None;
        }
        let raw = zstd::bulk::decompress(&piece.data, piece.size).ok()?;
        if raw.len() != piece.size {
            return None;
        }
        let page = decode(&raw)?;
        let ends = (page.first()?.0, page.last()?.0) == (piece.first, piece.last);
        let digest = page.iter().fold(*before, |digest, (index, command)| {
            chain::commit(&digest, *index, command)
        });
        (ends && digest == piece.digest).then_some(page)
    };
    good().ok_or(Error::HistoryMismatch)
}

fn encode(page: &Page) -> Vec<u8> {
    let mut out = vec![];
    for (index, command) in page {
        out.extend(index.to_be_bytes());
        out.extend((command.len() as u32).to_be_bytes());
        out.extend(command);
    }
    out
}

fn decode(mut raw: &[u8]) -> Option<Page> {
    let mut page = vec![];
    while !raw.is_empty() {
        let (index, rest) = raw.split_first_chunk()?;
        let (length, rest) = rest.split_first_chunk()?;
        let (command, rest) = rest.split_at_checked(u32::from_be_bytes(*length) as usize)?;
        page.push((u64::from_be_bytes(*index), command.to_vec()));
        raw = rest;
    }
    Some(page)
}

const SCHEMA: &str = "
CREATE TABLE pieces(
  last INTEGER PRIMARY KEY, first INTEGER NOT NULL, digest BLOB NOT NULL,
  size INTEGER NOT NULL, data BLOB NOT NULL);
CREATE TRIGGER pieces_no_update BEFORE UPDATE ON pieces
  BEGIN SELECT RAISE(ABORT,'pieces are permanent'); END;
CREATE TRIGGER pieces_no_delete BEFORE DELETE ON pieces
  BEGIN SELECT RAISE(ABORT,'pieces are permanent'); END;
DROP TRIGGER commits_no_delete;
CREATE TRIGGER commits_no_delete BEFORE DELETE ON commits
  WHEN NOT EXISTS(SELECT 1 FROM pieces WHERE first<=OLD.idx AND last>=OLD.idx)
  BEGIN SELECT RAISE(ABORT,'commits are append-only'); END;
";
